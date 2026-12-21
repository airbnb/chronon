
#     Copyright (C) 2023 The Chronon Authors.
#
#     Licensed under the Apache License, Version 2.0 (the "License");
#     you may not use this file except in compliance with the License.
#     You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#     Unless required by applicable law or agreed to in writing, software
#     distributed under the License is distributed on an "AS IS" BASIS,
#     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#     See the License for the specific language governing permissions and
#     limitations under the License.

import pytest, json

from ai.chronon import group_by, query
from ai.chronon.group_by import GroupBy, Derivation, TimeUnit, Window, Aggregation, Accuracy
from ai.chronon.api import ttypes
from ai.chronon.api.ttypes import EventSource, EntitySource, Operation


@pytest.fixture
def sum_op():
    return ttypes.Operation.SUM


@pytest.fixture
def min_op():
    return ttypes.Operation.MIN


@pytest.fixture
def days_unit():
    return ttypes.TimeUnit.DAYS


@pytest.fixture
def hours_unit():
    return ttypes.TimeUnit.HOURS


def event_source(table, topic=None):
    """
    Sample left join
    """
    return ttypes.EventSource(
        table=table,
        topic=topic,
        query=ttypes.Query(
            startPartition="2020-04-09",
            selects={
                "subject": "subject_sql",
                "event_id": "event_sql",
                "cnt": 1
            },
            timeColumn="CAST(ts AS DOUBLE)",
        ),
    )


def entity_source(snapshotTable, mutationTable):
    """
    Sample source
    """
    return ttypes.EntitySource(
        snapshotTable=snapshotTable,
        mutationTable=mutationTable,
        query=ttypes.Query(
            startPartition="2020-04-09",
            selects={
                "subject": "subject_sql",
                "event_id": "event_sql",
                "cnt": 1
            },
            timeColumn="CAST(ts AS DOUBLE)",
            mutationTimeColumn="__mutationTs",
            reversalColumn="is_reverse",
        ),
    )

def test_pretty_window_str(days_unit, hours_unit):
    """
    Test pretty window utils.
    """
    window = ttypes.Window(
        length=7,
        timeUnit=days_unit
    )
    assert group_by.window_to_str_pretty(window) == "7 days"
    window = ttypes.Window(
        length=2,
        timeUnit=hours_unit
    )
    assert group_by.window_to_str_pretty(window) == "2 hours"


def test_pretty_operation_str(sum_op, min_op):
    """
    Test pretty operation util.
    """
    assert group_by.op_to_str(sum_op) == "sum"
    assert group_by.op_to_str(min_op) == "min"


@pytest.mark.parametrize(
    "filename, expected_team",
    [("<ipython-input-1>", None), ("group_bys/payments/purchases.py", "payments")],
)
def test_group_by_caller_team(filename, expected_team):
    source = event_source("purchases")
    aggregation = Aggregation(input_column="cnt", operation=Operation.SUM)
    # Execute the same definition with the filename a notebook or a module would supply.
    definition = compile("GroupBy(source, ['subject'], [aggregation])", filename, "eval")
    gb = eval(definition, {"GroupBy": GroupBy, "source": source, "aggregation": aggregation})
    assert gb.metaData.team == expected_team


def test_select():
    """
    Test select builder
    """
    assert query.select('subject', event="event_expr") == {"subject": "subject", "event": "event_expr"}


def test_contains_windowed_aggregation(sum_op, min_op, days_unit):
    """
    Test checker for windowed aggregations
    """
    assert not group_by.contains_windowed_aggregation([])
    aggregations = [
        ttypes.Aggregation(inputColumn='event', operation=sum_op),
        ttypes.Aggregation(inputColumn='event', operation=min_op),
    ]
    assert not group_by.contains_windowed_aggregation(aggregations)
    aggregations.append(
        ttypes.Aggregation(
            inputColumn='event',
            operation=sum_op,
            windows=[ttypes.Window(length=7, timeUnit=days_unit)]
        )
    )
    assert group_by.contains_windowed_aggregation(aggregations)


def test_validator_ok():
    gb = group_by.GroupBy(
        sources=event_source("table"),
        keys=["subject"],
        aggregations=group_by.Aggregations(
            random=ttypes.Aggregation(inputColumn="event_id", operation=ttypes.Operation.SUM),
            event_id=ttypes.Aggregation(operation=ttypes.Operation.LAST),
            cnt=ttypes.Aggregation(operation=ttypes.Operation.COUNT),
            percentile=group_by.Aggregation(
                input_column="event_id", operation=group_by.Operation.APPROX_PERCENTILE([0.5, 0.75])
            ),
        ),
    )
    assert all([agg.inputColumn for agg in gb.aggregations if agg.operation != ttypes.Operation.COUNT])
    group_by.validate_group_by(gb)
    with pytest.raises(ValueError):
        fail_gb = group_by.GroupBy(
            sources=event_source("table"),
            keys=["subject"],
            aggregations=group_by.Aggregations(
                percentile=group_by.Aggregation(
                    input_column="event_id", operation=group_by.Operation.APPROX_PERCENTILE([1.5])
                ),
            ),
        )
    with pytest.raises(AssertionError):
        fail_gb = group_by.GroupBy(
            sources=event_source("table"),
            keys=["subject"],
            aggregations=None,
        )
    with pytest.raises(AssertionError):
        fail_gb = group_by.GroupBy(
            sources=entity_source("table", "mutationTable"),
            keys=["subject"],
            aggregations=None,
        )
    noagg_gb = group_by.GroupBy(
        sources=entity_source("table", None),
        keys=["subject"],
        aggregations=None,
    )

def test_validator_accuracy():
    with pytest.raises(AssertionError, match="SNAPSHOT accuracy should not be specified for streaming sources"):
        gb = group_by.GroupBy(
            sources=event_source("table", "topic"),
            keys=["subject"],
            aggregations=group_by.Aggregations(
                random=ttypes.Aggregation(inputColumn="event_id", operation=ttypes.Operation.SUM),
                event_id=ttypes.Aggregation(operation=ttypes.Operation.LAST),
                cnt=ttypes.Aggregation(operation=ttypes.Operation.COUNT),
                percentile=group_by.Aggregation(
                    input_column="event_id", operation=group_by.Operation.APPROX_PERCENTILE([0.5, 0.75])
                ),
            ),
            accuracy=Accuracy.SNAPSHOT,
        )
        assert all([agg.inputColumn for agg in gb.aggregations if agg.operation != ttypes.Operation.COUNT])
        group_by.validate_group_by(gb)

def test_generic_collector():
    aggregation = group_by.Aggregation(
        input_column="test", operation=group_by.Operation.APPROX_PERCENTILE([0.4, 0.2]))
    assert aggregation.argMap == {"k": "128", "percentiles": "[0.4, 0.2]"}


def test_select_sanitization():
    gb = group_by.GroupBy(
        sources=[
            ttypes.EventSource(  # No selects are spcified
                table="event_table1",
                query=query.Query(
                    selects=None,
                    time_column="ts"
                )
            ),
            ttypes.EntitySource(  # Some selects are specified
                snapshotTable="entity_table1",
                query=query.Query(
                    selects={
                        "key1": "key1_sql",
                        "event_id": "event_sql"
                    }
                )
            )
        ],
        keys=["key1", "key2"],
        aggregations=group_by.Aggregations(
            random=ttypes.Aggregation(inputColumn="event_id", operation=ttypes.Operation.SUM),
            event_id=ttypes.Aggregation(operation=ttypes.Operation.LAST),
            cnt=ttypes.Aggregation(operation=ttypes.Operation.COUNT),
        ),
    )
    required_selects = set(["key1", "key2", "event_id", "cnt"])
    assert set(gb.sources[0].events.query.selects.keys()) == required_selects
    assert set(gb.sources[0].events.query.selects.values()) == required_selects
    assert set(gb.sources[1].entities.query.selects.keys()) == required_selects
    assert set(gb.sources[1].entities.query.selects.values()) == set(["key1_sql", "key2", "event_sql", "cnt"])


def test_snapshot_with_hour_aggregation():
    with pytest.raises(AssertionError):
        group_by.GroupBy(
            sources=[
                ttypes.EntitySource(  # Some selects are specified
                    snapshotTable="entity_table1",
                    query=query.Query(
                        selects={
                            "key1": "key1_sql",
                            "event_id": "event_sql"
                        },
                        time_column="ts",
                    )
                )
            ],
            keys=["key1"],
            aggregations=group_by.Aggregations(
                random=ttypes.Aggregation(inputColumn="event_id", operation=ttypes.Operation.SUM, windows=[
                    ttypes.Window(1, ttypes.TimeUnit.HOURS),
                ]),
            ),
            backfill_start_date="2021-01-04",
        )


def test_additional_metadata():
    gb = group_by.GroupBy(
        sources=[
            ttypes.EventSource(
                table="event_table1",
                query=query.Query(
                    selects=None,
                    time_column="ts"
                )
            )
        ],
        keys=["key1", "key2"],
        aggregations=[group_by.Aggregation(input_column="event_id", operation=ttypes.Operation.SUM)],
        tags={"to_deprecate": True}
    )
    assert json.loads(gb.metaData.customJson)['groupby_tags']['to_deprecate']



def test_group_by_with_description():
    gb = group_by.GroupBy(
        sources=[
            ttypes.EventSource(
                table="event_table1",
                query=query.Query(
                    selects=None,
                    time_column="ts"
                )
            )
        ],
        keys=["key1", "key2"],
        aggregations=[group_by.Aggregation(input_column="event_id", operation=ttypes.Operation.SUM)],
        name="test.additional_metadata_gb",
        description="GroupBy description"
    )
    assert gb.metaData.description == "GroupBy description"


def test_derivation():
    derivation = Derivation(name="derivation_name", expression="derivation_expression")
    expected_derivation = ttypes.Derivation(
        name="derivation_name",
        expression="derivation_expression")

    assert derivation == expected_derivation


def test_derivation_with_description():
    derivation = Derivation(name="derivation_name", expression="derivation_expression", description="Derivation description")
    expected_derivation = ttypes.Derivation(
        name="derivation_name",
        expression="derivation_expression",
        metaData=ttypes.MetaData(description="Derivation description"))

    assert derivation == expected_derivation


def test_join_source_topic_validation():
    """Test that GroupBy with JoinSource validates parent join has a topic"""
    def make_join(left_source):
        return ttypes.Join(left=left_source, joinParts=[], metaData=ttypes.MetaData(name='t'))

    def make_gb(join, has_v=False):
        selects = {'k': 'k', 'v': 'v'} if has_v else {'k': 'k'}
        return ttypes.GroupBy(
            sources=[ttypes.Source(joinSource=ttypes.JoinSource(
                join=join, query=ttypes.Query(selects=selects, timeColumn='ts')))],
            keyColumns=['k'],
            aggregations=[ttypes.Aggregation(inputColumn='v', operation=ttypes.Operation.LAST)],
            metaData=ttypes.MetaData(name='t'))

    # Test 1: Join without topic should fail
    join_no_topic = make_join(ttypes.Source(events=ttypes.EventSource(
        table='t', topic=None, query=ttypes.Query(selects={'k': 'k'}, timeColumn='ts'))))
    with pytest.raises(AssertionError, match="parent join must have a topic"):
        group_by.validate_group_by(make_gb(join_no_topic))

    # Test 2: Join with EventSource topic should pass
    join_event = make_join(ttypes.Source(events=ttypes.EventSource(
        table='t', topic='topic', query=ttypes.Query(selects={'k': 'k'}, timeColumn='ts'))))
    group_by.validate_group_by(make_gb(join_event, has_v=True))

    # Test 3: Join with EntitySource mutationTopic should pass
    join_entity = make_join(ttypes.Source(entities=ttypes.EntitySource(
        snapshotTable='t', mutationTopic='topic', query=ttypes.Query(selects={'k': 'k'}, timeColumn='ts'))))
    group_by.validate_group_by(make_gb(join_entity, has_v=True))


def test_upload_schedule():
    """`upload_schedule` controls the cadence of the GroupBy upload job via customJson."""
    def make_gb(**kwargs):
        return group_by.GroupBy(
            sources=[
                ttypes.EventSource(
                    table="event_table",
                    query=query.Query(selects={"key1": "key1"}, time_column="ts")
                )
            ],
            keys=["key1"],
            aggregations=[group_by.Aggregation(input_column="key1", operation=ttypes.Operation.SUM)],
            online=True,
            **kwargs
        )

    # Default is daily and stays out of customJson, so compiled configs are unchanged.
    assert "uploadSchedule" not in json.loads(make_gb().metaData.customJson)
    assert "uploadSchedule" not in json.loads(make_gb(upload_schedule="@daily").metaData.customJson)

    for schedule in ["@weekly", "@monthly", "@quarterly"]:
        gb = make_gb(upload_schedule=schedule)
        assert json.loads(gb.metaData.customJson)["uploadSchedule"] == schedule
        # Setting it straight into customJson is equivalent, and validated the same way.
        gb = make_gb(uploadSchedule=schedule)
        assert json.loads(gb.metaData.customJson)["uploadSchedule"] == schedule

    for kwargs in [{"upload_schedule": "@hourly"}, {"uploadSchedule": "@hourly"}]:
        with pytest.raises(AssertionError, match="Invalid upload_schedule"):
            make_gb(**kwargs)


def test_upload_schedule_requires_batch_group_by():
    """A non-daily upload schedule is rejected for streaming/temporal group bys."""
    def make_gb(topic=None, **kwargs):
        return group_by.GroupBy(
            sources=[
                ttypes.EventSource(
                    table="event_table",
                    topic=topic,
                    query=query.Query(selects={"key1": "key1"}, time_column="ts")
                )
            ],
            keys=["key1"],
            aggregations=[group_by.Aggregation(input_column="key1", operation=ttypes.Operation.SUM)],
            online=True,
            **kwargs
        )

    with pytest.raises(AssertionError, match="without a streaming source"):
        make_gb(topic="events_topic", upload_schedule="@weekly")

    with pytest.raises(AssertionError, match="without a streaming source"):
        make_gb(topic="events_topic", uploadSchedule="@weekly")

    with pytest.raises(AssertionError, match="SNAPSHOT accuracy"):
        make_gb(accuracy=ttypes.Accuracy.TEMPORAL, upload_schedule="@weekly")

    # A streaming source on the default daily schedule stays valid.
    make_gb(topic="events_topic")
