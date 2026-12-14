# Review：8b653ad15b — 自引用 RTAS 在子查询和 Spark 3.2/3.3 上的防护（PR #11452，第三轮 review 后）

## 一、改动概述

PR 让读目标表的 REPLACE TABLE AS SELECT 要么读到 truncate 前的行，要么被拒绝：原地替换时把对目标表的 latest 读钉到替换前的 snapshot，钉不住的读（系统表、lateral vector search、3.2/3.3 上带 runtime filter 的 cache 计划）拒绝，不能原地替换的自引用拒绝，SparkCatalog 看到内部标记时不再删表重建。

JingsongLi 第三轮 review 的三条都成立（条目 1-3），Phase 1 另外找到 pin 用了 snapshot 的旧 schema（条目 4）。

## 二、Review 条目（按严重程度排序）

### 1. [HIGH · 正确性] 带 fallback branch 的表被钉住后丢掉 fallback 分支较新的行（CONFIRMED）

- 锚点：`paimon-spark/paimon-spark-common/src/main/scala/org/apache/spark/sql/execution/PaimonTableAsSelectHelper.scala:142`
- 问题：pin 调 `table.copy(scan.snapshot-id=N)`，FallbackReadFileStoreTable.rewriteOtherOptions 把 main 的 snapshot N 换算成时间，再取 fallback 分支在这个时间之前的 snapshot。main 最后一次提交之后 fallback 分支上的提交因此不在钉住的读里，而原查询读的是 fallback 分支最新的 snapshot。
- 失败场景：main 写 (1,0)，从这个 snapshot 建分支 fb，main 写 (2,0)，fb 写 (4,1)，设 `scan.fallback-branch=fb`；`SELECT * FROM q` 返回三行，`REPLACE TABLE q PARTITIONED BY (p) AS SELECT * FROM q` 成功且丢掉 (4,1)（review 在 3.2.4/3.3.4 复现，本地 3.5 用例复现）。
- 处置：已修复（SnapshotPin.pin 对 FallbackReadFileStoreTable 抛 UnsupportedOperationException，ChainGroupReadTable 是其子类一并拒绝；新增用例 “self-referencing RTAS on a table with a fallback branch is rejected”，不带修复时失败）

### 2. [HIGH · 正确性] 两个 catalog 指向同一 warehouse、写法不同时认不出自引用（CONFIRMED）

- 锚点：`paimon-spark/paimon-spark-common/src/main/scala/org/apache/spark/sql/execution/PaimonTableAsSelectHelper.scala:368`
- 问题：isRelationOf 用 Paimon `Path.equals` 比 location，比的是 URI 字符串；`/w/test.db/q` 和 `file:/w/test.db/q` 指同一目录但不相等，跨 catalog 别名读目标表时既不钉也不拒。ledger L9 原先以“存量、极端情况”站住，review 给出了数据丢失的复现，理由被推翻。
- 失败场景：catalog A 配 `warehouse=/w`，catalog B 配 `warehouse=file:///w`；`REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM B.test.q` 成功并把 q 清空。
- 处置：已修复（方案有调整：新增 locationId，按 FileIO.get 的规则把无 scheme 的路径当本地 file，规整成 scheme://authority/path 再比；不用 Hadoop makeQualified，因为它按 fs.defaultFS 补 scheme，会把本地路径和 HDFS 上同名路径当成一张表，正是 L9 担心的误钉；isRelationOf、isTable、SnapshotPin.matches 都改用它；新增用例 “self-referencing RTAS through another catalog of the same warehouse”，不带修复时失败）

### 3. [HIGH · 正确性] 通过别名 catalog 读目标表的系统表时认不出（CONFIRMED）

- 锚点：`paimon-spark/paimon-spark-common/src/main/scala/org/apache/spark/sql/execution/PaimonTableAsSelectHelper.scala:448`
- 问题：isBranchOrSystemTableOf 要求 relation.catalog 就是目标 catalog，再按名字比；系统表本身没有 location，另一个 catalog 下的 `q$snapshots` 既不按名字也不按 location 匹配，checkInPlaceReads 和 checkNonAtomicSelfReference 都放过。
- 失败场景：同一 warehouse 两个 catalog 名；`REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src WHERE id <= (SELECT count(*) FROM B.test.`q$snapshots`)` 成功，读到 truncate 产生的 snapshot；改分区的版本把表清空。
- 处置：已修复（其他 catalog 下名字带 `$` 的 relation 加载其基表，按 locationId 比；用例在条目 2 的测试里覆盖原地和非原地两种拒绝）

### 4. [MEDIUM · 正确性] pin 让表回到 snapshot 的旧 schema，最后一次提交后改过列的自引用 RTAS 报错（CONFIRMED）

- 锚点：`paimon-spark/paimon-spark-common/src/main/scala/org/apache/spark/sql/execution/PaimonTableAsSelectHelper.scala:142`
- 问题：`FileStoreTable.copy(dynamicOptions)` 走 copyInternal(tryTimeTravel = true)，带 scan.snapshot-id 时把 schema 换成该 snapshot 的 schema；查询按当前 schema 分析，relation output 里有新列。3.4+ 的 base 代码同样这样钉（存量），3.2/3.3 的 pinScans 是本 PR 新加的，同样受影响。
- 失败场景：`CREATE TABLE t (a INT, b INT)`、`INSERT (1,1)`、`ALTER TABLE t ADD COLUMNS (c INT)`、`REPLACE TABLE t AS SELECT a, b, c FROM t`，3.5 和 3.3 上都报 “c metadata column is not supported.”（本地探针）。
- 处置：已修复（方案有调整：先试 copyWithoutTimeTravel 保留当前 schema，但 PaimonSparkTableBase.newScanBuilder 每次扫描都会 table.copy(readOptions)，再次按 scan.snapshot-id 回到 snapshot 的 schema，仍报同样的错。第一版改成 schema 不同就拒绝，closing round 的 challenger 指出这会多拒 `ADD COLUMNS (c)` 后 `SELECT a, b` 这类 3.4+ 原本能跑的语句（条目 5）；最终版 checkSameColumns 只看查询实际读的目标列（3.4+ 用 readAttributes：输出、各节点 references、集合运算子节点输出；3.2/3.3 用 scan relation 的 output），按 field id、名字、类型比，不同则拒绝。新增用例覆盖加列、改列名、改类型被拒，以及不读新列、只改注释、只改 options 仍原地替换）

### 5. [MEDIUM · 行为兼容] 第一版 checkSameColumns 拒绝最后一次提交后改过 schema 的所有自引用 RTAS（CONFIRMED，Phase 3 新问题）

- 锚点：`paimon-spark/paimon-spark-common/src/main/scala/org/apache/spark/sql/execution/PaimonTableAsSelectHelper.scala:142`
- 问题：锚点按 round-1。第一版比较整个 schema 的 fields，DataField 相等还包括注释和默认值；`ADD COLUMNS (c)` 后只读 a、b 的查询、只改注释的表都被拒，而 3.4+ 的 pin 原本能处理不读新列的查询。
- 失败场景：`ALTER TABLE t ADD COLUMNS (c INT)` 后 `REPLACE TABLE t AS SELECT a, b FROM t` 报 “columns changed after the last commit”。
- 处置：已修复（见条目 4 最终版；authority 同时改为小写比较）

### 6. [LOW · 测试] lazily cached 用例名为”replaces in place”，只断言行（CONFIRMED）

- 锚点：`paimon-spark/paimon-spark-ut/src/test/scala/org/apache/paimon/spark/sql/DDLTestBase.scala:920`
- 问题：用例只查行，读到 cache 的删表重建同样得到这两行，”in place”没有被断言。
- 失败场景：将来回退成删表重建时这个用例仍通过。
- 处置：已修复（加 `max(schema_id) = 1` 断言，与同文件其他原地替换用例一致）

## 三、结论

条目 1-4 都会丢数据或让合法语句失败，已全部改掉并有用例；条目 5 是 Phase 3 发现的过度拒绝，已修复。条目 6 补强了原地替换的断言。
