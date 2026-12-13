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

// Two filters on ONE multi-value column (BigQuery ARRAY<STRUCT<v STRING>>, typed STRING) must stay two
// per-row predicates. A row is kept by `tags in [A,B]` when any of its values is A or B, so
// `tags in [A,B] and tags in [B,C]` keeps a row holding [A, C]; intersecting the lists into `tags = 'B'`
// drops it (a wrong count, not an empty one). Plain columns and Druid keep the merge as before.

const { expect } = require('chai');

const plywood = require('../plywood');

const { External, Expression, RefExpression, $, ply, r } = plywood;

const attributes = [
  { name: '__time', type: 'TIME', nativeType: 'TIMESTAMP' },
  { name: 'competitor', type: 'STRING', nativeType: 'STRING' },
  { name: 'price', type: 'NUMBER', nativeType: 'FLOAT64' },
  { name: 'tags', type: 'STRING', nativeType: 'ARRAY<STRUCT<v STRING>>' },
];

const REL = 'SELECT * FROM `p.d.a` JOIN `p.d.b` USING (k)';

const bigQuery = extra =>
  External.fromJS(Object.assign({ engine: 'bigquery', source: 'histories', attributes }, extra));

const statements = (ex, external) =>
  ex
    .simulateQueryPlan({ main: external })
    .flat()
    .map(q => (typeof q.query === 'string' ? q.query : q.query || q));

const elements = 'UNNEST(IF(ARRAY_LENGTH(`tags`)>0,`tags`,[STRUCT(CAST(NULL AS STRING) AS v)]))';
const exists = where => `EXISTS(SELECT 1 FROM ${elements} WHERE ${where})`;
const AB_SQL = exists("`v` IN ('A','B')");
const BC_SQL = exists("`v` IN ('B','C')");
const TWO = `FROM (SELECT t.*, ${AB_SQL} AS \`__mvp_0\`, ${BC_SQL} AS \`__mvp_1\` FROM \`histories\` AS t) AS t\nWHERE (\`__mvp_0\` AND \`__mvp_1\`)`;

const AB = $('tags').overlap(r(['A', 'B']));
const BC = $('tags').overlap(r(['B', 'C']));
const count = () => $('main').count();
const intersected = sql => sql.includes("(`v`='B')");

describe('simulate BigQuery: two filters on one multi-value column', () => {
  it('T1: both lists in one filter stay two per-row predicates', () => {
    expect(
      statements(
        ply()
          .apply('main', $('main').filter(AB.and(BC)))
          .apply('n', count()),
        bigQuery(),
      ),
    ).to.deep.equal([`SELECT\nCOUNT(*) AS \`__VALUE__\`\n${TWO}\nGROUP BY ()`]);
  });

  it('T2: as chained filters', () => {
    expect(
      statements(
        ply().apply('main', $('main').filter(AB).filter(BC)).apply('n', count()),
        bigQuery(),
      ),
    ).to.deep.equal([`SELECT\nCOUNT(*) AS \`__VALUE__\`\n${TWO}\nGROUP BY ()`]);
  });

  it('T3: one in the request filter, the other inside a measure, in a total', () => {
    const sql = statements(
      ply().apply('main', $('main').filter(AB)).apply('n', $('main').filter(BC).count()),
      bigQuery(),
    );
    expect(sql).to.deep.equal([`SELECT\nCOUNT(*) AS \`__VALUE__\`\n${TWO}\nGROUP BY ()`]);
  });

  it('T3 on a relation (withQuery): every statement has the prefix and both predicates', () => {
    const sql = statements(
      ply()
        .apply('main', $('main').filter(AB))
        .apply('n', $('main').filter(BC).count())
        .apply('p', $('main').filter(BC).sum('$price')),
      bigQuery({ withQuery: REL }),
    );
    expect(sql).to.have.length(1);
    expect(sql[0].startsWith(`WITH\n  __with__ AS (${REL})`)).to.equal(true);
    expect(sql[0]).to.include(AB_SQL);
    expect(sql[0]).to.include(BC_SQL);
    expect(intersected(sql[0])).to.equal(false);
  });

  it('T4: inside a split (measure filter and split operand filter)', () => {
    const viaMeasure = statements(
      ply()
        .apply('main', $('main').filter(AB))
        .apply('n', $('main').filter(BC).count())
        .apply(
          'S',
          $('main')
            .split('$competitor', 'c')
            .apply('n', $('main').filter(BC).count())
            .sort('$n', 'descending')
            .limit(5),
        ),
      bigQuery(),
    );
    expect(viaMeasure).to.have.length(2);
    expect(viaMeasure[0]).to.equal(`SELECT\nCOUNT(*) AS \`__VALUE__\`\n${TWO}\nGROUP BY ()`);
    expect(viaMeasure[1]).to.include(AB_SQL);
    expect(viaMeasure[1]).to.include(BC_SQL);

    const viaOperand = statements(
      ply()
        .apply('main', $('main').filter(AB))
        .apply('n', count())
        .apply(
          'S',
          $('main')
            .filter(BC)
            .split('$competitor', 'c')
            .apply('n', count())
            .sort('$n', 'descending')
            .limit(5),
        ),
      bigQuery(),
    );
    expect(viaOperand).to.have.length(2);
    expect(viaOperand[1]).to.equal(
      `SELECT\n\`competitor\` AS \`c\`,\nCOUNT(*) AS \`n\`\n${TWO}\nGROUP BY 1\nORDER BY IS_NAN(\`n\`) IS TRUE DESC, \`n\` DESC\nLIMIT 5`,
    );
    for (const sql of viaMeasure.concat(viaOperand)) expect(intersected(sql)).to.equal(false);
  });

  it('T5: tags = A and tags = B is not FALSE (a row can hold both)', () => {
    const filter = $('tags')
      .is(r('A'))
      .and($('tags').is(r('B')));
    expect(
      statements(ply().apply('main', $('main').filter(filter)).apply('n', count()), bigQuery()),
    ).to.deep.equal([
      `SELECT\nCOUNT(*) AS \`__VALUE__\`\nFROM (SELECT t.*, ${exists(
        "(`v`='A')",
      )} AS \`__mvp_0\`, ${exists(
        "(`v`='B')",
      )} AS \`__mvp_1\` FROM \`histories\` AS t) AS t\nWHERE (\`__mvp_0\` AND \`__mvp_1\`)\nGROUP BY ()`,
    ]);
  });

  it('T6: on a plain column the two lists are still intersected, as before', () => {
    const filter = $('competitor')
      .overlap(r(['A', 'B']))
      .and($('competitor').overlap(r(['B', 'C'])));
    expect(
      statements(ply().apply('main', $('main').filter(filter)).apply('n', count()), bigQuery()),
    ).to.deep.equal([
      "SELECT\nCOUNT(*) AS `__VALUE__`\nFROM `histories` AS t\nWHERE (`competitor`='B')\nGROUP BY ()",
    ]);
  });

  it('T7: Druid (native and SQL) gives the same query as before the change', () => {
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
    const oneFilter = ply()
      .apply('main', $('main').filter(day.and(AB).and(BC)))
      .apply('n', count());
    const inMeasure = ply()
      .apply('main', $('main').filter(day.and(AB)))
      .apply('n', $('main').filter(BC).count());
    // Recorded with the build of e723505 (before this change)
    const native = {
      queryType: 'timeseries',
      dataSource: 'wiki',
      intervals: '2026-12-10T00Z/2026-12-11T00Z',
      granularity: 'all',
      filter: { type: 'selector', dimension: 'tags', value: 'B' },
      aggregations: [{ name: '__VALUE__', type: 'count' }],
    };
    const sql =
      'SELECT\nCOUNT(*) AS "__VALUE__"\nFROM "wiki" AS t\nWHERE ((TIMESTAMP \'2026-12-10 00:00:00\'<="__time" AND "__time"<TIMESTAMP \'2026-12-11 00:00:00\') AND ("tags"=\'B\'))\nGROUP BY ()';
    expect(statements(oneFilter, druid('druid'))).to.deep.equal([native]);
    expect(statements(inMeasure, druid('druid'))).to.deep.equal([native]);
    expect(statements(oneFilter, druid('druidsql'))).to.deep.equal([sql]);
    expect(statements(inMeasure, druid('druidsql'))).to.deep.equal([sql]);
  });

  it('T8: tags in [A,B] or tags in [B,C] still merges to the three values (that merge is right)', () => {
    expect(
      statements(
        ply()
          .apply('main', $('main').filter(AB.or(BC)))
          .apply('n', count()),
        bigQuery(),
      ),
    ).to.deep.equal([
      `SELECT\nCOUNT(*) AS \`__VALUE__\`\nFROM (SELECT t.*, ${exists(
        "`v` IN ('A','B','C')",
      )} AS \`__mvp_0\` FROM \`histories\` AS t) AS t\nWHERE \`__mvp_0\`\nGROUP BY ()`,
    ]);
  });

  it('marks only the multi-value column, and the mark survives valueOf, toJS and fromJS', () => {
    const datasetType = bigQuery().getRawFullType().datasetType;
    expect(datasetType.tags).to.deep.equal({ type: 'STRING', multiValue: true });
    expect(datasetType.competitor).to.deep.equal({ type: 'STRING' });

    const typed = $('main')
      .filter(AB)
      .changeInTypeContext({ type: 'DATASET', datasetType: { main: bigQuery().getFullType() } });
    const ref = typed.expression.operand;
    expect(ref).to.be.instanceOf(RefExpression);
    expect(ref.multiValue).to.equal(true);
    expect(ref.toJS()).to.deep.equal({ op: 'ref', name: 'tags', type: 'STRING', multiValue: true });
    expect(Expression.fromJS(ref.toJS()).multiValue).to.equal(true);
    expect(new RefExpression(ref.valueOf()).multiValue).to.equal(true);

    // A plain reference serialises exactly as before
    expect($('competitor', 'STRING').toJS()).to.deep.equal({
      op: 'ref',
      name: 'competitor',
      type: 'STRING',
    });
    expect('multiValue' in $('competitor', 'STRING').valueOf()).to.equal(false);
  });
});
