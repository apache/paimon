/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * This file is an adaptation of Spark's grammar files.
*/

/* This file is based on source code from the Iceberg Project (http://iceberg.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

grammar PaimonSqlExtensions;

@lexer::members {
  /**
   * Verify whether current token is a valid decimal token (which contains dot).
   * Returns true if the character that follows the token is not a digit or letter or underscore.
   *
   * For example:
   * For char stream "2.3", "2." is not a valid decimal token, because it is followed by digit '3'.
   * For char stream "2.3_", "2.3" is not a valid decimal token, because it is followed by '_'.
   * For char stream "2.3W", "2.3" is not a valid decimal token, because it is followed by 'W'.
   * For char stream "12.0D 34.E2+0.12 "  12.0D is a valid decimal token because it is followed
   * by a space. 34.E2 is a valid decimal token because it is followed by symbol '+'
   * which is not a digit or letter or underscore.
   */
  public boolean isValidDecimal() {
    int nextChar = _input.LA(1);
    if (nextChar >= 'A' && nextChar <= 'Z' || nextChar >= '0' && nextChar <= '9' ||
      nextChar == '_') {
      return false;
    } else {
      return true;
    }
  }

  /**
   * This method will be called when we see '/*' and try to match it as a bracketed comment.
   * If the next character is '+', it should be parsed as hint later, and we cannot match
   * it as a bracketed comment.
   *
   * Returns true if the next character is '+'.
   */
  public boolean isHint() {
    int nextChar = _input.LA(1);
    if (nextChar == '+') {
      return true;
    } else {
      return false;
    }
  }
}

singleStatement
    : statement ';'* EOF
    ;

statement
    : CALL multipartIdentifier '(' (callArgument (',' callArgument)*)? ')'                  #call
    | SHOW TAGS multipartIdentifier                                                         #showTags
    | ALTER TABLE multipartIdentifier createReplaceTagClause                                #createOrReplaceTag
    | ALTER TABLE multipartIdentifier DELETE TAG (IF EXISTS)? identifier                    #deleteTag
    | ALTER TABLE multipartIdentifier RENAME TAG identifier TO identifier                   #renameTag
    | COPY INTO multipartIdentifier ('(' columnList ')')?
      FROM sourcePath=STRING
      fileFormatClause
      patternClause?
      forceClause?
      onErrorClause?                                                                        #copyIntoTable
    | COPY INTO targetPath=STRING
      FROM multipartIdentifier
      fileFormatClause
      overwriteClause?                                                                      #copyIntoLocation
    | CREATE TABLE (IF NOT EXISTS)? target=multipartIdentifier
        LIKE source=multipartIdentifier ( . )*?                                             #createTableLike
    | CREATE MATERIALIZED VIEW (IF NOT EXISTS)? multipartIdentifier
      (PARTITIONED BY '(' partitionColumns+=columnList ')'
       | COMMENT comments+=STRING
       | TBLPROPERTIES tableProps+=propertyList)*
      AS query=materializedViewQuery                                                        #createMaterializedView
    | REFRESH MATERIALIZED VIEW multipartIdentifier                                         #refreshMaterializedView
    | COPY INTO targetPath=STRING
      FROM query=parenBlock
      fileFormatClause
      overwriteClause?                                                                      #copyIntoLocationFromQuery
  ;

// Capture the definition verbatim and let Spark parse the query.
materializedViewQuery
    : (~';')+
    ;

// A parenthesized block with balanced parentheses, used to capture an inline subquery verbatim,
// e.g. the (SELECT ...) in `COPY INTO <location> FROM (SELECT ...)`. A recursive rule is required
// (rather than '(' .*? ')') so that nested parentheses such as `WHERE x IN (1, 2)` are matched
// correctly. The raw subquery text is later extracted from the token stream by the AST builder.
parenBlock
  : '(' ( parenBlock | ~('(' | ')') )* ')'
  ;

callArgument
    : expression                    #positionalArgument
    | identifier '=>' expression    #namedArgument
    ;

createReplaceTagClause
    : CREATE TAG (IF NOT EXISTS)? identifier tagOptions
    | (CREATE OR)? REPLACE TAG identifier tagOptions
    ;

tagOptions
  : (AS OF VERSION snapshotId)? (timeRetain)?
  ;

snapshotId
  : number
  ;

timeRetain
  : RETAIN number timeUnit
  ;

timeUnit
  : DAYS
  | HOURS
  | MINUTES
  ;

columnList
  : identifier (',' identifier)*
  ;

fileFormatClause
  : FILE_FORMAT '=' '(' fileFormatOption (',' fileFormatOption)* ')'
  ;

fileFormatOption
  : key=identifier '=' fileFormatValue
  ;

fileFormatValue
  : STRING                                                             #stringFormatValue
  | identifier                                                         #identFormatValue
  | booleanValue                                                       #boolFormatValue
  | INTEGER_VALUE                                                      #intFormatValue
  | '(' STRING (',' STRING)* ')'                                       #listFormatValue
  ;

patternClause
  : PATTERN '=' STRING
  ;

forceClause
  : FORCE '=' booleanValue
  ;

onErrorClause
  : ON_ERROR '=' (ABORT_STATEMENT | CONTINUE | SKIP_FILE)
  ;

overwriteClause
  : OVERWRITE '=' booleanValue
  ;

propertyList
    : '(' property (',' property)* ')'
    ;

property
    : propertyKey '='? propertyValue
    ;

propertyKey
    : STRING
    | multipartIdentifier
    ;

propertyValue
    : INTEGER_VALUE
    | DECIMAL_VALUE
    | booleanValue
    | STRING
    ;

expression
    : constant
    | stringMap
    | stringArray
    ;

constant
    : number                          #numericLiteral
    | booleanValue                    #booleanLiteral
    | STRING+                         #stringLiteral
    | identifier STRING               #typeConstructor
    ;

stringMap
    : MAP '(' constant (',' constant)* ')'
    ;

stringArray
    : ARRAY '(' (constant (',' constant)*)? ')'
    ;

booleanValue
    : TRUE | FALSE
    ;

number
    : MINUS? EXPONENT_VALUE           #exponentLiteral
    | MINUS? DECIMAL_VALUE            #decimalLiteral
    | MINUS? INTEGER_VALUE            #integerLiteral
    | MINUS? BIGINT_LITERAL           #bigIntLiteral
    | MINUS? SMALLINT_LITERAL         #smallIntLiteral
    | MINUS? TINYINT_LITERAL          #tinyIntLiteral
    | MINUS? DOUBLE_LITERAL           #doubleLiteral
    | MINUS? FLOAT_LITERAL            #floatLiteral
    | MINUS? BIGDECIMAL_LITERAL       #bigDecimalLiteral
    ;

multipartIdentifier
    : parts+=identifier ('.' parts+=identifier)*
    ;

identifier
    : IDENTIFIER              #unquotedIdentifier
    | quotedIdentifier        #quotedIdentifierAlternative
    | nonReserved             #unquotedIdentifier
    ;

quotedIdentifier
    : BACKQUOTED_IDENTIFIER
    ;

nonReserved
    : ALTER | AS | CALL | CREATE | DAYS | DELETE | EXISTS | HOURS | IF | LIKE
    | NOT | OF | OR | TABLE | REPLACE | RETAIN | VERSION | TAG
    | MATERIALIZED | REFRESH | VIEW | PARTITIONED | BY | COMMENT | TBLPROPERTIES
    | TRUE | FALSE
    | ARRAY | MAP
    | COPY | INTO | FROM | FILE_FORMAT | PATTERN | FORCE | ON_ERROR | ABORT_STATEMENT | CONTINUE | SKIP_FILE | OVERWRITE
    | CSV
    | JSON
    | PARQUET
    ;

ALTER: 'ALTER';
AS: 'AS';
BY: 'BY';
CALL: 'CALL';
COMMENT: 'COMMENT';
CREATE: 'CREATE';
DAYS: 'DAYS';
DELETE: 'DELETE';
EXISTS: 'EXISTS';
HOURS: 'HOURS';
IF : 'IF';
LIKE: 'LIKE';
MATERIALIZED: 'MATERIALIZED';
MINUTES: 'MINUTES';
NOT: 'NOT';
OF: 'OF';
OR: 'OR';
PARTITIONED: 'PARTITIONED';
REFRESH: 'REFRESH';
RENAME: 'RENAME';
REPLACE: 'REPLACE';
RETAIN: 'RETAIN';
SHOW: 'SHOW';
TABLE: 'TABLE';
TAG: 'TAG';
TAGS: 'TAGS';
TBLPROPERTIES: 'TBLPROPERTIES';
TO: 'TO';
VERSION: 'VERSION';
VIEW: 'VIEW';

TRUE: 'TRUE';
FALSE: 'FALSE';

MAP: 'MAP';
ARRAY: 'ARRAY';

COPY: 'COPY';
INTO: 'INTO';
FROM: 'FROM';
FILE_FORMAT: 'FILE_FORMAT';
PATTERN: 'PATTERN';
FORCE: 'FORCE';
ON_ERROR: 'ON_ERROR';
ABORT_STATEMENT: 'ABORT_STATEMENT';
CONTINUE: 'CONTINUE';
SKIP_FILE: 'SKIP_FILE';
OVERWRITE: 'OVERWRITE';
CSV: 'CSV';
JSON: 'JSON';
PARQUET: 'PARQUET';

PLUS: '+';
MINUS: '-';

STRING
    : '\'' ( ~('\''|'\\') | ('\\' .) )* '\''
    | '"' ( ~('"'|'\\') | ('\\' .) )* '"'
    ;

BIGINT_LITERAL
    : DIGIT+ 'L'
    ;

SMALLINT_LITERAL
    : DIGIT+ 'S'
    ;

TINYINT_LITERAL
    : DIGIT+ 'Y'
    ;

INTEGER_VALUE
    : DIGIT+
    ;

EXPONENT_VALUE
    : DIGIT+ EXPONENT
    | DECIMAL_DIGITS EXPONENT {isValidDecimal()}?
    ;

DECIMAL_VALUE
    : DECIMAL_DIGITS {isValidDecimal()}?
    ;

FLOAT_LITERAL
    : DIGIT+ EXPONENT? 'F'
    | DECIMAL_DIGITS EXPONENT? 'F' {isValidDecimal()}?
    ;

DOUBLE_LITERAL
    : DIGIT+ EXPONENT? 'D'
    | DECIMAL_DIGITS EXPONENT? 'D' {isValidDecimal()}?
    ;

BIGDECIMAL_LITERAL
    : DIGIT+ EXPONENT? 'BD'
    | DECIMAL_DIGITS EXPONENT? 'BD' {isValidDecimal()}?
    ;

IDENTIFIER
    : (LETTER | DIGIT | '_')+
    ;

BACKQUOTED_IDENTIFIER
    : '`' ( ~'`' | '``' )* '`'
    ;

fragment DECIMAL_DIGITS
    : DIGIT+ '.' DIGIT*
    | '.' DIGIT+
    ;

fragment EXPONENT
    : 'E' [+-]? DIGIT+
    ;

fragment DIGIT
    : [0-9]
    ;

fragment LETTER
    : [A-Z]
    ;

SIMPLE_COMMENT
    : '--' ('\\\n' | ~[\r\n])* '\r'? '\n'? -> channel(HIDDEN)
    ;

BRACKETED_COMMENT
    : '/*' {!isHint()}? (BRACKETED_COMMENT|.)*? '*/' -> channel(HIDDEN)
    ;

WS
    : [ \r\n\t]+ -> channel(HIDDEN)
    ;

// Catch-all for anything we can't recognize.
// We use this to be able to ignore and recover all the text
// when splitting statements with DelimiterLexer
UNRECOGNIZED
    : .
    ;
