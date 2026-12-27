"""Offline checks for the v2 design. Never import the legacy application."""

import json
import re
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
API = (DOCS / "API-Endpunktkatalog.md").read_text(encoding="utf-8")
MODEL = (DOCS / "Datenbankmodell-Backend.md").read_text(encoding="utf-8")


class ContractChecks(unittest.TestCase):
    def test_examples_and_links(self):
        for path in [*DOCS.glob("API-*.md"), *DOCS.glob("*-Backend.md"),
                     DOCS / "Technische-Architektur.md", DOCS / "SMUBot-v2.md", ROOT / "AGENTS.md"]:
            text = path.read_text(encoding="utf-8")
            for link in re.findall(r"\]\(([^)]+)\)", text):
                if ":" not in link and not link.startswith("#"):
                    self.assertTrue((path.parent / link.split("#")[0]).exists(), link)
            for block in re.findall(r"```json\n(.*?)\n```", text, re.S):
                json.loads(block)
            for example in re.findall(r'^(?:data: )?(\{".*\})$|`(\{".*?\})`', text, re.M):
                json.loads(example[0] or example[1])

    def test_routes_and_permissions(self):
        routes = {}
        matrix = API.split("## 3.")[0]
        pattern = r"^\| `(GET|PATCH|POST|DELETE|PUT) ([^`]+)` \| (.*?) \|"
        for method, path, access in re.findall(pattern, API.split("## 9.")[0], re.M):
            for action in re.findall(r"`([a-z]+\.[a-z]+)`", access):
                self.assertIn(f"`{action}`", matrix)
            for prefix, parent in [("E", "S/queue/{entry_id}"), ("P", "C/playlists/{playlist_id}"),
                                   ("S", "C/sessions/{session_id}"), ("C", "/channels/{channel_id}")]:
                if path.startswith(prefix):
                    path = parent + path[1:]
            self.assertTrue(path.startswith("/"), path)
            key = method + " " + re.sub(r"\{[^}]+\}", "{}", path)
            self.assertNotIn(key, routes)
            routes[key] = access
        self.assertEqual(len(routes), 70)
        self.assertEqual(routes["POST /channels/{}/users/{}/adjustments"], "`points.adjust`")
        self.assertEqual(routes["POST /channels/{}/sessions/{}/queue/{}/prioritize"], "`queue.prioritize`")
        self.assertEqual(routes["GET /channels/{}/keys"], "`keys.manage`")


class IndexChecks(unittest.TestCase):
    """Run the documented indexes on minimal tables, not a production migration."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE sessions(channel_id, ended_at);
            CREATE TABLE queue_entries(id, channel_id, song_id, state, previous_entry_id, session_id, position);
            CREATE TABLE playbacks(entry_id, reverted_at);
            CREATE TABLE priority_grants(entry_id, session_id, channel_user_id, source, released_at);
            CREATE TABLE point_entries(id, channel_user_id, reverses_id, grant_id, reason);
            CREATE TABLE source_events(channel_id, channel_user_id, event_type, awarded_points);
        """)
        sql, = re.findall(r"```sql\n(.*?)\n```", MODEL, re.S)
        self.db.executescript(sql)

    def reject(self, sql):
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.execute(sql)

    def test_channel_isolation(self):
        self.db.execute("INSERT INTO sessions VALUES (1,1),(1,NULL),(2,NULL)")
        self.reject("INSERT INTO sessions VALUES (1,NULL)")
        self.db.execute("INSERT INTO queue_entries VALUES (1,1,7,'open',NULL,1,1),(2,2,7,'open',NULL,2,1)")
        self.reject("INSERT INTO queue_entries VALUES (3,1,7,'open',NULL,1,2)")

    def test_session_transfer_and_playback(self):
        self.db.execute("INSERT INTO queue_entries VALUES (2,1,7,'played',1,2,1)")
        self.reject("INSERT INTO queue_entries VALUES (3,1,7,'open',1,2,2)")
        self.db.execute("INSERT INTO playbacks VALUES (2,1),(2,NULL)")
        self.reject("INSERT INTO playbacks VALUES (2,NULL)")

    def test_sub_priority_per_session(self):
        self.db.execute("INSERT INTO priority_grants VALUES (1,1,4,'sub_free',2),"
                        "(2,1,4,'sub_free',NULL),(3,2,4,'sub_free',NULL)")
        self.reject("INSERT INTO priority_grants VALUES (4,1,4,'sub_free',NULL)")
        self.reject("INSERT INTO priority_grants VALUES (2,1,4,'points',NULL)")

    def test_debit_refund_and_follow(self):
        self.db.execute("INSERT INTO point_entries VALUES (1,4,NULL,2,'priority_debit'),(2,4,1,2,'refund')")
        self.reject("INSERT INTO point_entries VALUES (3,4,1,2,'refund')")
        self.reject("INSERT INTO point_entries VALUES (4,4,NULL,2,'priority_debit')")
        self.db.execute("INSERT INTO source_events VALUES (1,4,'follow',0),(2,4,'follow',1)")
        self.reject("INSERT INTO source_events VALUES (1,4,'follow',1)")


if __name__ == "__main__":
    unittest.main(verbosity=2)
