import io
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))
from operations_cost_intelligence import spark_style as F
from operations_cost_intelligence.errors import AnalysisError
from operations_cost_intelligence.spark_style import DataFrame, col

# Tiny labelled test fixture only, never presented as project data.
ROWS = [
    {"fuel": "wind", "perc": 40.0, "hour": 3},
    {"fuel": "wind", "perc": 60.0, "hour": 4},
    {"fuel": "gas", "perc": 30.0, "hour": 18},
    {"fuel": "gas", "perc": None, "hour": 19},
    {"fuel": None, "perc": 10.0, "hour": 12},
]


class Laziness(unittest.TestCase):
    def test_callable_source_not_called_until_action(self):
        calls = []

        def source():
            calls.append(1)
            return [dict(r) for r in ROWS]

        plan = (DataFrame.from_rows(source)
                .filter(col("perc") > 20)
                .select("fuel", "perc")
                .orderBy(col("perc").desc()))
        self.assertEqual(calls, [])
        self.assertEqual([r["perc"] for r in plan.collect()],
                         [60.0, 40.0, 30.0])
        self.assertEqual(len(calls), 1)

    def test_unknown_column_raises_at_action_not_transform(self):
        plan = DataFrame.from_rows(ROWS).select("nope")  # no raise yet
        with self.assertRaises(AnalysisError):
            plan.collect()

    def test_explain_shows_plan_without_executing(self):
        calls = []
        plan = (DataFrame.from_rows(lambda: calls.append(1) or ROWS)
                .groupBy("fuel").agg(F.avg("perc").alias("avg_perc"))
                .orderBy("fuel"))
        text = plan.explain()
        self.assertIn("Aggregate", text)
        self.assertIn("Sort", text)
        self.assertEqual(calls, [])


class Transformations(unittest.TestCase):
    def test_select_filter_with_column_alias(self):
        out = (DataFrame.from_rows(ROWS)
               .withColumn("double_perc", col("perc") * 2)
               .filter(col("fuel") == "wind")
               .select("hour", col("double_perc").alias("dp"))
               .orderBy("hour").collect())
        self.assertEqual(out, [{"hour": 3, "dp": 80.0},
                               {"hour": 4, "dp": 120.0}])

    def test_filter_drops_null_and_false(self):
        out = DataFrame.from_rows(ROWS).filter(col("perc") > 5).collect()
        self.assertEqual(len(out), 4)  # None perc dropped, not kept

    def test_null_propagates_through_arithmetic_and_comparison(self):
        out = (DataFrame.from_rows(ROWS)
               .select((col("perc") + 1).alias("plus"),
                       (col("perc") > 1).alias("big"))
               .collect())
        self.assertEqual(out[3], {"plus": None, "big": None})

    def test_three_valued_logic(self):
        rows = [{"a": False, "b": None}, {"a": True, "b": None},
                {"a": True, "b": True}]
        out = (DataFrame.from_rows(rows)
               .select((col("a") & col("b")).alias("and_v"),
                       (col("a") | col("b")).alias("or_v")).collect())
        self.assertEqual(out, [{"and_v": False, "or_v": None},
                               {"and_v": None, "or_v": True},
                               {"and_v": True, "or_v": True}])

    def test_when_otherwise_and_isin_and_is_null(self):
        out = (DataFrame.from_rows(ROWS)
               .withColumn("band",
                           F.when(col("perc").isNull(), "missing")
                            .when(col("perc") >= 50, "high")
                            .otherwise("low"))
               .filter(col("fuel").isin("wind", "gas"))
               .select("band").collect())
        self.assertEqual([r["band"] for r in out],
                         ["low", "high", "low", "missing"])

    def test_division_by_zero_is_null(self):
        out = (DataFrame.from_rows([{"x": 1}])
               .select((col("x") / 0).alias("y")).collect())
        self.assertEqual(out, [{"y": None}])

    def test_drop_distinct_limit_count(self):
        frame = DataFrame.from_rows(ROWS + [dict(ROWS[0])])
        self.assertEqual(frame.count(), 6)
        self.assertEqual(frame.distinct().count(), 5)
        self.assertEqual(frame.limit(2).count(), 2)
        self.assertEqual(frame.drop("hour").columns, ["fuel", "perc"])


class Aggregation(unittest.TestCase):
    def test_groupby_agg_null_semantics(self):
        out = (DataFrame.from_rows(ROWS).groupBy("fuel")
               .agg(F.avg("perc").alias("avg_perc"),
                    F.sum("perc").alias("sum_perc"),
                    F.count("*").alias("rows"),
                    F.count("perc").alias("non_null"),
                    F.min("perc").alias("min_perc"),
                    F.max("perc").alias("max_perc"))
               .orderBy("fuel").collect())
        # ASC nulls first: the None fuel group leads.
        self.assertEqual(out[0]["fuel"], None)
        by_fuel = {r["fuel"]: r for r in out}
        self.assertEqual(by_fuel["wind"]["avg_perc"], 50.0)
        self.assertEqual(by_fuel["gas"]["avg_perc"], 30.0)  # None ignored
        self.assertEqual(by_fuel["gas"]["rows"], 2)
        self.assertEqual(by_fuel["gas"]["non_null"], 1)

    def test_all_null_group_avg_is_none_not_zero(self):
        out = (DataFrame.from_rows([{"g": "a", "v": None}]).groupBy("g")
               .agg(F.avg("v").alias("avg_v"), F.count("*").alias("n"))
               .collect())
        self.assertEqual(out, [{"g": "a", "avg_v": None, "n": 1}])

    def test_global_agg_on_empty_input_returns_one_row(self):
        out = (DataFrame.from_rows([]).agg(
            F.count("*").alias("n"), F.avg("v").alias("avg_v")).collect())
        self.assertEqual(out, [{"n": 0, "avg_v": None}])

    def test_groupby_on_empty_input_returns_no_rows(self):
        out = (DataFrame.from_rows([]).groupBy("g")
               .agg(F.count("*").alias("n")).collect())
        self.assertEqual(out, [])

    def test_default_agg_name_is_spark_like(self):
        out = DataFrame.from_rows(ROWS).agg(F.avg("hour")).collect()
        self.assertIn("avg(hour)", out[0])


class Ordering(unittest.TestCase):
    def test_order_by_desc_nulls_last(self):
        out = (DataFrame.from_rows(ROWS).select("perc")
               .orderBy(col("perc").desc()).collect())
        self.assertEqual([r["perc"] for r in out],
                         [60.0, 40.0, 30.0, 10.0, None])

    def test_order_by_multi_key_mixed_direction(self):
        rows = [{"a": 1, "b": 2}, {"a": 1, "b": 5}, {"a": 0, "b": 9}]
        out = (DataFrame.from_rows(rows)
               .orderBy("a", col("b").desc()).collect())
        self.assertEqual(out, [{"a": 0, "b": 9}, {"a": 1, "b": 5},
                               {"a": 1, "b": 2}])


class Errors(unittest.TestCase):
    def test_aggregate_in_select_raises(self):
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows(ROWS).select(F.avg("perc")).collect()

    def test_non_aggregate_in_agg_raises(self):
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows(ROWS).groupBy("fuel").agg(col("perc"))

    def test_duplicate_output_names_raise(self):
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows(ROWS).select("fuel", "fuel").collect()

    def test_incomparable_comparison_raises_named_error(self):
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows(ROWS).filter(col("fuel") > 3).collect()

    def test_bad_source_and_bad_arguments_raise(self):
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows([1, 2]).collect()
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows(ROWS).filter("perc > 1")
        with self.assertRaises(AnalysisError):
            DataFrame.from_rows(ROWS).limit(-1)
        with self.assertRaises(AnalysisError):
            F.avg("*")

    def test_show_prints_table_with_null(self):
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            DataFrame.from_rows(ROWS).select("fuel", "perc").show(2)
        text = buffer.getvalue()
        self.assertIn("wind", text)
        self.assertIn("only showing top 2 rows", text)


if __name__ == "__main__":
    unittest.main()
