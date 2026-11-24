import csv
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
import uuid
import zipfile

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

from citibike.cleaning import REQUIRED_COLUMNS, STANDARD_COLUMNS, clean_row


def row(
    ride_id="A000000000000001",
    start="2023-01-02 08:00:00",
    end="2023-01-02 08:10:00",
    user="member",
    station="S1",
    bike="classic_bike",
):
    return dict(
        ride_id=ride_id,
        rideable_type=bike,
        started_at=start,
        ended_at=end,
        member_casual=user,
        start_station_name="Testowa " + station,
        start_station_id=station,
        end_station_name="Koniec",
        end_station_id="S3",
        start_lat="40.7",
        start_lng="-74",
        end_lat="40.8",
        end_lng="-73.9",
    )


class DataQualityTests(unittest.TestCase):
    def test_archive_path_validation(self):
        from citibike.download import _members

        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("C:\\outside.csv", "data")
        with zipfile.ZipFile(buffer) as archive:
            with self.assertRaises(ValueError):
                list(_members(archive))

    def test_duration_across_spring_dst(self):
        document, reason = clean_row(row(start="2023-03-12 01:50:00", end="2023-03-12 03:10:00"))
        self.assertIsNone(reason)
        self.assertEqual(document["duration_seconds"], 1200)
        self.assertEqual(document["start_hour"], 1)

    def test_ambiguous_fall_dst_rejected(self):
        document, reason = clean_row(row(start="2023-11-05 01:10:00", end="2023-11-05 02:10:00"))
        self.assertIsNone(document)
        self.assertEqual(reason, "niepoprawny_lub_niejednoznaczny_czas")

    def test_negative_duration_and_missing_station(self):
        self.assertEqual(clean_row(row(end="2023-01-02 07:59:59"))[1], "czas_niedodatni")
        values = row()
        values["start_station_id"] = ""
        values["start_lat"] = ""
        document, reason = clean_row(values)
        self.assertIsNone(reason)
        self.assertIsNone(document["start_station_id"])
        self.assertIsNone(document["start_lat"])

    def test_nonfinite_coordinate_rejected(self):
        values = row()
        values["start_lat"] = "NaN"
        self.assertEqual(clean_row(values)[1], "niepoprawne_wspolrzedne")


class MapReduceStreamingTests(unittest.TestCase):
    def test_mapper_combiner_reducer_and_headerless_split(self):
        from citibike.mr_mapper import run_mapper
        from citibike.mr_reducer import run_reducer
        from citibike.mapreduce import parse_mapreduce_output

        split1_buf = io.StringIO()
        w1 = csv.DictWriter(split1_buf, fieldnames=list(STANDARD_COLUMNS))
        w1.writeheader()
        w1.writerow(row("A000000000000001", end="2023-01-02 08:10:00", user="member", station="S1"))
        w1.writerow(row("A000000000000002", end="2023-01-02 08:30:00", user="member", station="S1"))

        # Simulate second HDFS block split without CSV header row + 1 invalid row:
        split2_buf = io.StringIO()
        w2 = csv.DictWriter(split2_buf, fieldnames=list(STANDARD_COLUMNS))
        w2.writerow(row("A000000000000003", end="2023-01-02 08:40:00", user="casual", station="S2", bike="electric_bike"))
        w2.writerow(row("A000000000000004", end="2023-01-02 07:59:00", user="member", station="S1"))

        map1_out, comb1_out = io.StringIO(), io.StringIO()
        run_mapper(io.StringIO(split1_buf.getvalue()), map1_out)
        run_reducer(io.StringIO("\n".join(sorted(map1_out.getvalue().splitlines()))), comb1_out)

        map2_out, comb2_out = io.StringIO(), io.StringIO()
        run_mapper(io.StringIO(split2_buf.getvalue()), map2_out)
        run_reducer(io.StringIO("\n".join(sorted(map2_out.getvalue().splitlines()))), comb2_out)

        shuffled = sorted((comb1_out.getvalue() + comb2_out.getvalue()).splitlines())
        reduced_out = io.StringIO()
        run_reducer(io.StringIO("\n".join(shuffled)), reduced_out)

        parsed = parse_mapreduce_output(reduced_out.getvalue())
        self.assertEqual(parsed["summary"]["count"], 3)
        self.assertAlmostEqual(parsed["summary"]["mean_minutes"], 80.0 / 3.0)
        self.assertEqual(parsed["quality"]["read"], 4)
        self.assertEqual(parsed["quality"]["rejected"], 1)
        users = {u["_id"]: u for u in parsed["users"]}
        self.assertAlmostEqual(users["member"]["mean_minutes"], 20.0)
        self.assertAlmostEqual(users["member"]["stddev_minutes"], 10.0)
        self.assertAlmostEqual(users["casual"]["mean_minutes"], 40.0)
        self.assertEqual(parsed["stations"][0]["_id"], "S1")
        self.assertEqual(parsed["stations"][0]["count"], 2)


class WebScrapingUnitTests(unittest.TestCase):
    def test_wikipedia_and_weather_correlation(self):
        from citibike.scraper import parse_wikipedia_citibike
        from citibike.analysis import compute_weather_correlation

        wiki_html = """
        <html><body>
        <table class="infobox">
          <tr><th>Operator</th><td>Motivate [ 1 ] : 3</td></tr>
          <tr><th>Number of vehicles</th><td>33,000 (September 2023) [ 2 ]</td></tr>
        </table>
        </body></html>
        """
        facts = parse_wikipedia_citibike(wiki_html)
        by_id = {f["_id"]: f["value"] for f in facts}
        self.assertEqual(by_id["operator"], "Motivate")
        self.assertEqual(by_id["number_of_vehicles"], "33,000 (September 2023)")

        days = [
            {"_id": f"2023-01-0{i}", "count": 50000 + i * 10000, "mean_minutes": 10.0 + i, "casual_count": 5000, "electric_count": 20000}
            for i in range(1, 7)
        ]
        weather = [
            {"_id": f"2023-01-0{i}", "temp_mean_c": float(i * 4), "temp_max_c": float(i * 4 + 3), "precip_mm": 0.0, "snow_cm": 0.0, "is_rainy": False, "weather_category": "umiarkowanie_5_22C"}
            for i in range(1, 7)
        ]
        corr = compute_weather_correlation(days, weather)
        self.assertEqual(corr["matched_days"], 6)
        self.assertAlmostEqual(corr["pearson_temp_vs_rides"], 1.0, places=6)


@unittest.skipUnless(os.environ.get("CITIBIKE_TEST_MONGO") == "1", "Wymaga działającej instancji MongoDB")
class MongoIntegrationTests(unittest.TestCase):
    def test_tls_auth_and_pipeline_idempotency(self):
        from pymongo import MongoClient
        from pymongo.errors import PyMongoError
        from citibike.storage import (
            compass_connection_info,
            ensure_mongo,
            inspect_security,
            sync_databases,
        )
        from citibike.importer import import_files
        from citibike.analysis import analyze
        from citibike.locking import database_lock

        connection = ensure_mongo()
        sec = inspect_security(connection)
        self.assertTrue(sec["tls_enabled"])
        self.assertTrue(sec["authenticated"])

        # Verify unauthenticated connection is denied:
        ca_file = compass_connection_info()["local_ca_file"]
        host, port = connection.address
        unauth = MongoClient(
            f"mongodb://{host}:{port}/?tls=true",
            tls=True,
            tlsCAFile=ca_file,
            serverSelectionTimeoutMS=2000,
        )
        try:
            with self.assertRaises(PyMongoError):
                unauth["citibike_2023"].metadata.find_one()
        finally:
            unauth.close()

        database_name = "citibike_test_" + uuid.uuid4().hex
        replica_name = database_name + "_replica"
        db = connection[database_name]
        replica_db = connection[replica_name]
        try:
            with tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                fixtures = [
                    row(),
                    row("A000000000000002", end="2023-01-02 08:30:00"),
                    row("A000000000000003", end="2023-01-02 08:40:00", user="casual", station="S2"),
                    row(),
                    row("A000000000000004", end="2023-01-02 07:59:00"),
                ]
                with (directory / "fixture.csv").open("w", encoding="utf-8", newline="") as out:
                    writer = csv.DictWriter(out, fieldnames=sorted(REQUIRED_COLUMNS))
                    writer.writeheader()
                    writer.writerows(fixtures)

                counts = import_files(db, csv_dir=directory, batch_size=2, mode="sample")
                self.assertEqual(counts["read"], 5)
                self.assertEqual(counts["rejected"], 1)
                self.assertEqual(counts["duplicate_write_attempts"], 1)
                self.assertEqual(db.trips.count_documents({}), 3)

                before = db.imports.find_one()["counts"]
                import_files(db, csv_dir=directory, batch_size=2, mode="sample")
                self.assertEqual(db.trips.count_documents({}), 3)
                self.assertEqual(db.imports.find_one()["counts"], before)

                with database_lock(db):
                    with self.assertRaisesRegex(RuntimeError, "Inny proces importu"):
                        import_files(db, csv_dir=directory, batch_size=2, mode="sample")

                values, output = analyze(db, output_dir=directory / "results", secondary_dbs=[replica_db])
                self.assertEqual(values["summary"]["count"], 3)
                self.assertAlmostEqual(values["summary"]["mean_minutes"], 80 / 3)
                groups = {x["_id"]: x for x in values["users"]}
                self.assertEqual(groups["member"]["mean_minutes"], 20)
                self.assertEqual(groups["member"]["stddev_minutes"], 10)
                self.assertEqual(groups["casual"]["mean_minutes"], 40)
                self.assertEqual(values["stations"][0]["count"], 2)
                self.assertEqual(sum(x["count"] for x in values["hours"]), 3)
                self.assertTrue((output / "wyniki.html").exists())

                # Verify idempotent sync between two databases:
                sync_databases(db, replica_db)
                count_before = replica_db.results.count_documents({})
                sync_databases(db, replica_db)
                self.assertEqual(replica_db.results.count_documents({}), count_before)
                self.assertGreater(count_before, 0)
        finally:
            connection.drop_database(database_name)
            connection.drop_database(replica_name)
            connection.close()


if __name__ == "__main__":
    unittest.main()
