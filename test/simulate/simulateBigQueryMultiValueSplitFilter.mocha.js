/*
 * Copyright 2026 Flipflow
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// A split on a BigQuery multi-value column (ARRAY<STRUCT<v STRING>>, typed STRING, marked multiValue) followed by
// a filter on its own groups: `$main.filter(tags in [A,B]).split($tags, t).filter($t in [A,B])`. The rows kept by
// the row filter hold other values too (a row with [A, X] passes), so the group filter must stay a filter on the
// groups (HAVING), as Druid keeps it for its SET-typed multi-value dimensions (listFiltered). Pushed down into the
// rows it merges with the identical row filter and disappears: the split then lists X as a group. The front writes
// this shape for every multi-value split with a filter on the same dimension (applyDimensionFilter).

const { expect } = require('chai');

const plywood = require('../plywood');

const { External, $, ply, r } = plywood;

const attributes = [
  { name: '__time', type: 'TIME', nativeType: 'TIMESTAMP' },
  { name: 'competitor', type: 'STRING', nativeType: 'STRING' },
  { name: 'price', type: 'NUMBER', nativeType: 'FLOAT64' },
  { name: 'tags', type: 'STRING', nativeType: 'ARRAY<STRUCT<v STRING>>' },
];

const bigQuery = extra =>
  External.fromJS(Object.assign({ engine: 'bigquery', source: 'histories', attributes }, extra));

const statements = (ex, external) =>
  ex
    .simulateQueryPlan({ main: external })
    .flat()
    .map(q => (typeof q.query === 'string' ? q.query : q.query || q));

const AB = $('tags').overlap(r(['A', 'B']));
const count = () => $('main').count();

const splitWithGroupFilter = (rowFilter, key, label, groupFilter) =>
  ply()
    .apply('main', $('main').filter(rowFilter))
    .apply('n', count())
    .apply(
      'S',
      $('main')
        .split(key, label)
        .filter(groupFilter)
        .apply('n', count())
        .sort('$n', 'descending')
        .limit(5),
    );

describe('simulate BigQuery: a filter on the groups of a multi-value split', () => {
  it('S1: stays a filter on the groups (HAVING), the row filter stays too', () => {
    const sql = statements(
      splitWithGroupFilter(AB, '$tags', 'tags', $('tags').overlap(r(['A', 'B']))),
      bigQuery(),
    );
    expect(sql).to.have.length(2);
    expect(sql[1]).to.include('LEFT JOIN UNNEST(t.`tags`) AS __mvs_0');
    expect(sql[1]).to.include('WHERE `__mvp_0`');
    expect(sql[1]).to.include("GROUP BY 1\nHAVING `tags` IN ('A','B')\nORDER BY");
  });

  it('S2: under another label', () => {
    const sql = statements(
      splitWithGroupFilter(AB, '$tags', 'T', $('T').overlap(r(['A', 'B']))),
      bigQuery(),
    );
    expect(sql[1]).to.include("GROUP BY 1\nHAVING `T` IN ('A','B')\nORDER BY");
  });

  it('S3: a text match on the groups (contains) is a HAVING too', () => {
    const contains = $('tags').contains(r('a'), 'ignoreCase');
    const sql = statements(splitWithGroupFilter(contains, '$tags', 'tags', contains), bigQuery());
    expect(sql[1]).to.include(
      "GROUP BY 1\nHAVING STRPOS(LOWER(CAST(`tags` AS STRING)),LOWER('a'))>0\nORDER BY",
    );
  });

  it('S4: a group filter that differs from the row filter keeps both', () => {
    const sql = statements(
      splitWithGroupFilter(AB, '$tags', 'tags', $('tags').overlap(r(['B', 'C']))),
      bigQuery(),
    );
    expect(sql[1]).to.include("HAVING `tags` IN ('B','C')");
    expect(sql[1]).to.include("`v` IN ('A','B')");
  });

  it('S5: on a plain column the group filter is still pushed into the rows, as before (no HAVING)', () => {
    const plain = $('competitor').overlap(r(['A', 'B']));
    const sql = statements(
      splitWithGroupFilter(plain, '$competitor', 'competitor', plain),
      bigQuery(),
    );
    expect(sql).to.deep.equal([
      "SELECT\nCOUNT(*) AS `__VALUE__`\nFROM `histories` AS t\nWHERE `competitor` IN ('A','B')\nGROUP BY ()",
      "SELECT\n`competitor` AS `competitor`,\nCOUNT(*) AS `n`\nFROM `histories` AS t\nWHERE `competitor` IN ('A','B')\nGROUP BY 1\nORDER BY IS_NAN(`n`) IS TRUE DESC, `n` DESC\nLIMIT 5",
    ]);
  });

  it('S6: Druid (native and SQL) gives the same queries as before the change', () => {
    const druidAttributes = [
      { name: '__time', type: 'TIME' },
      { name: 'competitor', type: 'STRING' },
      { name: 'tags', type: 'STRING' },
      { name: 'price', type: 'NUMBER' },
    ];
    const day = $('__time').overlap(
      new Date('2026-12-10T00:00:00Z'),
      new Date('2026-12-11T00:00:00Z'),
    );
    const druid = engine =>
      External.fromJS({
        engine,
        source: 'wiki',
        timeAttribute: '__time',
        attributes: druidAttributes,
        allowSelectQueries: true,
      });
    const ex = splitWithGroupFilter(day.and(AB), '$tags', 'tags', $('tags').overlap(r(['A', 'B'])));
    // Recorded with the build of bd37393 (before this change)
    expect(JSON.stringify(statements(ex, druid('druid')))).to.equal(DRUID_NATIVE_BEFORE);
    expect(JSON.stringify(statements(ex, druid('druidsql')))).to.equal(DRUID_SQL_BEFORE);
  });
});

const DRUID_NATIVE_BEFORE =
  '[{"queryType":"timeseries","dataSource":"wiki","intervals":"2026-12-10T00Z/2026-12-11T00Z","granularity":"all","filter":{"type":"in","dimension":"tags","values":["A","B"]},"aggregations":[{"name":"__VALUE__","type":"count"}]},{"queryType":"topN","dataSource":"wiki","intervals":"2026-12-10T00Z/2026-12-11T00Z","granularity":"all","filter":{"type":"in","dimension":"tags","values":["A","B"]},"dimension":{"type":"default","dimension":"tags","outputName":"tags"},"aggregations":[{"name":"n","type":"count"}],"metric":"n","threshold":5}]';
const DRUID_SQL_BEFORE =
  '["SELECT\\nCOUNT(*) AS \\"__VALUE__\\"\\nFROM \\"wiki\\" AS t\\nWHERE ((TIMESTAMP \'2026-12-10 00:00:00\'<=\\"__time\\" AND \\"__time\\"<TIMESTAMP \'2026-12-11 00:00:00\') AND \\"tags\\" IN (\'A\',\'B\'))\\nGROUP BY ()","SELECT\\n\\"tags\\" AS \\"tags\\",\\nCOUNT(*) AS \\"n\\"\\nFROM \\"wiki\\" AS t\\nWHERE ((TIMESTAMP \'2026-12-10 00:00:00\'<=\\"__time\\" AND \\"__time\\"<TIMESTAMP \'2026-12-11 00:00:00\') AND \\"tags\\" IN (\'A\',\'B\'))\\nGROUP BY 1\\nORDER BY \\"n\\" DESC\\nLIMIT 5"]';
