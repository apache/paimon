<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"). You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Data Evolution 物化表增量刷新设计

首版支持单张 Data Evolution 源表上的确定性过滤与逐行投影。每个源行产生零行或一行。Teleop 投影把
`payload` 转成顺序固定的 `pose_200 ARRAY<FLOAT>`，保留查询键。目标是独立的 Data Evolution 表，
使用 `file.format=row`、`bucket=-1`、行跟踪和 deletion vectors。

一次刷新把源数据固定在快照 `H`，并用当前 schema 读取。发布后，目标表应等价于对这些数据完整执行
物化定义。上一轮已发布的源快照 `L` 由目标快照记录。目标写入显式保存源 `_ROW_ID` 到
`source_row_id`，目标内部的 `_ROW_ID`
由目标表分配。这样两个业务键或投影值相同的源行仍可分别更新或删除。

```mermaid
flowchart LR
    S["源元数据 (L, H]"] --> P["合并受影响的源 row ranges"]
    P --> N["从固定快照 H 读取并投影"]
    P --> O["按 source_row_id 查目标现值"]
    N --> W["计算新增、变更和移除"]
    O --> W
    W --> C["一个目标快照发布 ROW 文件、DV 和 H"]
```

## 发现上游变更

对 `(L, H]` 中的快照读取 data delta manifests 和 deletion-vector 索引元数据，产出可能变更的行范围。
首版按全表唯一的源行 ID 合并相邻或重叠范围。在历史快照上读取元数据和需要比较的 DV，最后在
`H` 上读一次业务数据。
以上一个快照的 `nextRowId` 区分新增 ID 与已有 ID。普通新增文件的区间由
`firstRowId` 与 `rowCount` 确定。缺少可信的行范围或历史时，从 `H` 重建整表。

| 上游变化 | 受影响的范围 |
| --- | --- |
| 新增普通数据文件，分配了新行 ID | 整个新增范围。即使文件未写入某个依赖列，默认值或 NULL 也可能让新行命中谓词 |
| 给已有行写部分列文件 | 解析文件的 schema ID 和 `writeCols`。写入范围与依赖列有交集时，加入相应行范围 |
| 覆盖、删除分区或回滚为最新快照 | 纳入移除和新增的行范围，包括恢复旧 ID 的行与常量投影 |
| DV-only 删除或恢复旧可见性 | 比较相邻快照的 DV。对同一 anchor 将变化的位点转换为源行 ID。anchor 或范围发生变化时保守纳入旧、新范围 |
| 标准 Data Evolution compaction、manifest compaction、统计或普通索引更新 | 能确认行身份、查询值和行可见性保持等价时，推进源快照进度即可。无法确认的文件改写按变更范围重读 |
| 行 ID 重分配、范围重排、源身份或快照谱系不匹配 | 在固定 `H` 重建整表 |

依赖列按 schema field ID 绑定，包括 SELECT、WHERE 以及目标分区表达式。根据文件的写入 schema 解析
`writeCols`，兼容省略清单、列重命名和写入嵌套字段的情况。首版依赖顶层列，更新依赖列的任意子字段
都算命中。部分列文件可能覆盖完整文件组，计划出的范围可以大于真正修改的行集合。
全局索引刷新已有 `DataEvolutionUtils.fileFields`、字段版本和 projected manifest 读取的实现可参考。
[全局索引刷新规划器](../paimon-core/src/main/java/org/apache/paimon/globalindex/DataEvolutionGlobalIndexRefreshPlanner.java)

`APPEND` 表示新增了物理文件。同一类提交也可以只写历史行的部分列。`delta` 增量扫描筛掉
`OVERWRITE`，而现有 append `diff` 会消除两边共享的数据文件。DV-only 删除时，数据文件可以完全相同。
因此变更规划直接使用 `ManifestList.readDeltaManifests` 和 `IndexFileHandler`，以快照的逻辑读结果作为
计算输入。 [现有增量扫描](../paimon-core/src/main/java/org/apache/paimon/table/source/snapshot/IncrementalDeltaStartingScanner.java)
· [快照差量扫描](../paimon-core/src/main/java/org/apache/paimon/table/source/snapshot/SnapshotReaderImpl.java)

`reassign_row_id` 在一次 `OVERWRITE` 中替换 base manifest，delta manifest 可以为空。先查
`SerializationAssignment.planFile(snapshot)` 的快照本地标记。还需识别未被普通新增文件解释的
行 ID 分配、范围重排和缺少可信历史的情况。遇到这些情况时，刷新走重建路径。
在有可用映射的后续版本，可以用旧到新行范围映射迁移身份。
[行 ID 重分配提交](../paimon-core/src/main/java/org/apache/paimon/append/dataevolution/DataEvolutionRowIdReassigner.java)
· [重分配标记](../paimon-core/src/main/java/org/apache/paimon/append/dataevolution/SerializationAssignment.java)

保留行范围和历史文件版本的普通 Data Evolution compaction 可以跳过重算。带新行 ID 分配的 COMPACT
触发重建。 [普通 DE compaction](../paimon-core/src/main/java/org/apache/paimon/append/dataevolution/DataEvolutionNormalCompactTask.java)

## 计算目标变化

用 `ReadBuilder.withReadType(...).withRowRanges(...)` 从固定的 `H` 读取 `_ROW_ID` 和依赖列。
用相同候选范围查询目标的 `source_row_id`，得到旧结果及写 DV 所需的 anchor 和行位置。目标
`source_row_id` BTree 服务刷新，`(clip_id, data_revision, record_index)` BTree 服务窗口查询。
已知是新分配的源 ID 时，可以省掉目标旧值查找。离散范围过多时，合并部分相邻范围用于文件剪枝，
读到行后仍用原始范围精确筛选。

| 旧目标结果 | 新投影结果 | 提交动作 |
| --- | --- | --- |
| 无 | 有 | 写完整 ROW |
| 有 | 无 | 给旧行写 DV |
| 有 | 有且值变化 | 给旧行写 DV，再写一条完整新 ROW |
| 无 | 无 | 推进源快照进度 |
| 有 | 有且值相同 | 推进源快照进度 |

旧结果来自目标表，源端只从 `H` 读取 Variant。在本轮候选范围内，按源行身份比较旧、新结果，
包括谓词由真变假、由假变真、删除和多次更新。相同源 ID 在一轮只计算最终版本。保留完整 ROW
写入使当前查询键和 `pose_200` 能继续从一个物理行读取。

## 发布与恢复

先用 `H` 做初始物化，在目标快照写入源表身份、分支、源 snapshot ID 和 UUID、定义版本及依赖 schema。
后续每轮读取目标快照的已发布游标作为 `L`。刷新从存储核对快照身份，识别跨 Catalog 回滚后复用的
快照 ID。源谱系、历史元数据、绑定类型或定义版本失效时，从确定的 `H` 重建结果及游标。要持续走增量
路径，源表保留策略需覆盖 `L` 及待处理区间。调用方使用
`ConsumerManager` 保留快照时，可以在目标发布后推进上游 consumer。

ROW 文件和 DV 索引变更以 `DataIncrement` 提交，归入同一 `ManifestCommittable`，并用
`addProperty` 写入新游标。DV 复用 `BaseAppendDeleteFileMaintainer`，通过
`CommitMessageImpl.withCheckFromSnapshot` 指定 DV 冲突检查的起点。没有数据变更但需要推进游标时，
提交带属性的空 committable。目标 compaction 和索引维护提交要继承已发布游标，避免原刷新快照过期后
丢失进度。目标通过删除缺失 manifest 修复时清除游标，下一轮刷新重建目标。
[删除算子组装 DV 提交](../paimon-flink/paimon-flink-common/src/main/java/org/apache/paimon/flink/dataevolution/DataEvolutionDeleteOperator.java)
· [提交属性](../paimon-core/src/main/java/org/apache/paimon/manifest/ManifestCommittable.java)

每次刷新固定预期目标快照和持久化 schema。提交时在底层重试中校验两者，任一变化时抛出
`ConcurrentModificationException`，调用方可重新执行刷新。一次调用内部复用同一提交身份来识别
已经发布的内部重试。发布前失败时回收已经暂存的文件。发布结果不明确时保留文件，重试重新读取
目标的已发布游标。如果该游标已到达同一个 `H`，直接返回。ROW、DV 和游标在同一个快照中发布，
回填和重建也使用同样的条件提交。在以文件 rename 发布快照的 Catalog 上，做破坏性回滚或替换
分支时需要暂停刷新和其他写入。多个 JVM 共用本地仓库时，应串行写入，或使用提供提交锁或原子
compare-and-set 的 Catalog。
[提交和重试入口](../paimon-core/src/main/java/org/apache/paimon/table/sink/TableCommitImpl.java)

目标 BTree 可以按新增范围增量补建。索引补齐前，刷新端和在线读端用 `scalar-index.search-mode=full`
回读未覆盖行。需要 `fast` 模式的消费者可以读已确认索引覆盖的目标快照。
[索引覆盖与刷新](docs/multimodal-table/global-index/manage-indexes.mdx)

## Java 调用方式

`DataEvolutionMaterializedTableRefresh` 接收源表和专用目标表、按顺序绑定的源顶层列、定义版本以及
过滤和投影函数。函数返回目标 schema 顺序的字段，省略自动填充的 `source_row_id`。返回 `null` 会过滤
该源行。过滤条件或投影语义改变时，使用新的定义版本触发重建。
[Java 刷新入口](../paimon-core/src/main/java/org/apache/paimon/table/materialized/DataEvolutionMaterializedTableRefresh.java)

```java
DataEvolutionMaterializedTableRefresh refresh =
        new DataEvolutionMaterializedTableRefresh(
                source, target, Arrays.asList("payload", "clip_id"), "poses-v1", projection);
long sourceSnapshotId = refresh.refresh();
```

集成测试从 Parquet Variant 源列读取并提取类型化结果，核对目标的物理 ROW 文件、部分列更新、连续
DV-only 删除、提交结果不明后的重试、并发提交、索引覆盖和历史缺口重建。
[Java 集成测试](../paimon-core/src/test/java/org/apache/paimon/table/materialized/DataEvolutionMaterializedTableRefreshTest.java)

## Spark 4.1 调用方式

用 `CREATE TABLE` 建 ROW 目标表，并把单表 `SELECT` 存到 `materialized-table.definition-query`
表属性中。Spark 在 `CALL paimon.sys.refresh_materialized_table(table => 'db.pose_mv')`
时绑定过滤和投影，交由同一个 Java 刷新器计算变更并发布快照。首次物化和后续刷新共用该入口。
[Spark SQL 示例](docs/spark/procedures/metadata.md#refresh_materialized_table)
