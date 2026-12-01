"""Run: python test_delete.py. Never connects to a database."""
import os
import unittest
from unittest import mock

os.environ["MONGODB_URI"] = "mongodb://localhost/fake"
os.environ["DELETE_PASSWORD"] = "right"

with mock.patch("pymongo.MongoClient"):
    import server

URL = "/api/jobs/" + "0" * 24


class DeletePassword(unittest.TestCase):
    def setUp(self):
        self.delete_one = server.jobs_collection.delete_one
        self.delete_one.reset_mock()
        self.delete_one.return_value.deleted_count = 1
        self.http = server.app.test_client()

    def test_refused(self):
        for body in (None, {}, [], "right", {"password": ""}, {"password": "wrong"},
                     {"password": 1}, {"password": None}, {"password": "é"}, {"password": "\ud800"}):
            self.assertEqual(self.http.delete(URL, json=body).status_code, 403, body)
        self.assertEqual(self.http.delete(URL).status_code, 403)
        self.delete_one.assert_not_called()

    def test_unset_password_refuses_everything(self):
        with mock.patch.object(server, "DELETE_PASSWORD", ""):
            self.assertEqual(self.http.delete(URL, json={"password": ""}).status_code, 503)
        self.delete_one.assert_not_called()

    def test_right_password_deletes(self):
        self.assertEqual(self.http.delete(URL, json={"password": "right"}).status_code, 200)
        self.delete_one.assert_called_once()


if __name__ == "__main__":
    unittest.main()
