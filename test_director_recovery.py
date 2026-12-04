"""Movie ID, rank and request budget when a title/year search needs disambiguation."""
import unittest
from unittest.mock import patch

import reconcile


def movie(mid, title, year, original=None):
    return {"id": mid, "title": title, "original_title": original or title,
            "release_date": f"{year}-09-01"}


def credit(name):
    return {"crew": [{"job": "Director", "name": name}]} if name else {}


class RecoveryTest(unittest.TestCase):
    def run_query(self, query, year, director, hits, credits, titles=None):
        calls = {}

        def details(mid, append="credits"):
            self.assertNotIn(mid, calls, "duplicate detail lookup")
            calls[mid] = append
            record = (titles or {}).get(mid, {}) if "translations" in append else {}
            return record, credit(credits.get(mid))

        with patch.object(reconcile, "get_movie_details", side_effect=details), \
             patch.object(reconcile, "search_tmdb_api", side_effect=lambda q, year=None: hits.get(year, [])):
            rows = reconcile.search_tmdb(query, year, director)
        self.assertLessEqual(len(calls), 10)
        return rows, calls

    def test_exact_year_father_beyond_first_ten_gets_compared(self):
        wrong = movie(1396385, "FATHER", 2024)
        otec = movie(1516518, "Father", 2025, "Otec")
        fillers = [movie(i, f"Another Father {i}", 2024) for i in range(12)]
        rows, _ = self.run_query("Father", 2025, "Tereza Nvotova",
                                 {2024: [wrong, *fillers], 2025: [wrong, otec]},
                                 {1396385: "Caio Omena", 1516518: "Tereza Nvotová"})
        self.assertEqual([(r["id"], r["score"]) for r in rows if r["match"]], [("1516518", 100)])
        self.assertEqual(rows[0]["id"], "1516518")
        self.assertIn(("1396385", False), [(r["id"], r["match"]) for r in rows])

    def test_pierce_needs_a_title_not_just_the_director_and_year(self):
        en_garde = movie(1426963, "En Garde", 2024)
        pierce = movie(940247, "Pierce", 2024, "刺心切骨")
        for fields, confirmed in [
            ({"translations": {"translations": [{"data": {"title": "En garde"}}]}}, True),
            ({"alternative_titles": {"titles": [{"title": "En garde"}]}}, True),
            ({"translations": {"translations": [{"data": {"overview": "En garde"}}]}}, False),
            ({}, False),
        ]:
            with self.subTest(fields=fields):
                rows, calls = self.run_query("En garde", 2024, "Nelicia Low", {2024: [en_garde, pierce]},
                                             {1426963: "Michael Yu", 940247: "Nelicia Low"}, {940247: fields})
                self.assertEqual(calls, {1426963: "credits", 940247: "credits,alternative_titles,translations"})
                self.assertEqual([r["id"] for r in rows if r["match"]], ["940247"] if confirmed else [])
                if confirmed:
                    self.assertEqual(rows[0]["id"], "940247")
                self.assertIn(("1426963", 70), [(r["id"], r["score"]) for r in rows])

    def test_original_title_can_confirm_but_a_one_year_gap_cannot(self):
        first = movie(1, "Example", 2024)
        for release in (2023, 2024):
            with self.subTest(release=release):
                rows, _ = self.run_query("Example", 2024, "Jane Smith",
                                         {2024: [first, movie(2, "Exemple", release, "Example")]},
                                         {1: "Caio Omena", 2: "Jane Smith"})
                self.assertEqual([r["id"] for r in rows if r["match"]], ["2"] if release == 2024 else [])

    def test_two_confirmed_peers_or_one_with_missing_credits_stay_for_review(self):
        hits = {2024: [movie(1, "Example", 2024), movie(2, "Example", 2024)]}
        for peer in ["Jane Smith", None]:
            with self.subTest(peer=peer):
                rows, _ = self.run_query("Example", 2024, "Jane Smith", hits, {1: "Jane Smith", 2: peer})
                self.assertEqual(len(rows), 2)
                self.assertFalse(any(r["match"] for r in rows))

    def test_budget_does_not_break_a_tie(self):
        hits = {2024: [movie(i, "Example", 2024) for i in range(11)]}
        credits = dict.fromkeys(range(11), "Caio Omena")
        credits.update({0: "Jane Smith", 10: "Jane Smith"})
        rows, calls = self.run_query("Example", 2024, "Jane Smith", hits, credits)
        self.assertEqual(len(calls), 10)
        self.assertFalse(any(r["match"] for r in rows))
