"""Offline regression tests for the match flag. Run: python -m unittest -v"""
import unittest
from unittest.mock import call, patch

import reconcile


FATHER = {"id": 1396385, "title": "FATHER", "release_date": "2024-12-05"}
EN_GARDE = {"id": 1426963, "title": "En Garde", "release_date": "2024-09-27"}
EXAMPLE = {"id": 42, "title": "Example", "release_date": "2024-01-01"}


def director(name):
    return {"job": "Director", "name": name}


class DirectorMatchTest(unittest.TestCase):
    def search(self, movie, year, name, crew, *, shortcut):
        # Put the same candidate in either a year-scoped search or the general search.
        def search_api(query, year=None):
            if year is None or (shortcut and str(year) == movie["release_date"][:4]):
                return [movie]
            return []

        with patch.object(reconcile, "search_tmdb_api", side_effect=search_api) as search, \
             patch.object(reconcile, "get_movie_details", return_value=({}, {"crew": crew})) as details:
            row, = reconcile.search_tmdb(movie["title"], year, name)
        self.assertEqual(row["id"], str(movie["id"]))
        self.assertEqual(search.call_count, 3 if shortcut else 4)
        self.assertEqual(details.call_args_list, [call(movie["id"])] if name else [])
        return row["score"], row["match"]

    def test_scored_father_with_a_different_director(self):
        self.assertEqual(self.search(FATHER, 2025, "Tereza Nvotova", [director("Caio Omena")],
                                     shortcut=False), (60, False))

    def test_title_year_shortcut_with_a_different_director(self):
        self.assertEqual(self.search(EN_GARDE, 2024, "Nelicia Low", [director("Michael Yu")],
                                     shortcut=True), (100, False))

    def test_either_codirector_can_match_without_accents(self):
        crew = [director("Other Person"), director("Tereza Nvotová")]
        for shortcut, score in [(True, 100), (False, 90)]:
            with self.subTest(shortcut=shortcut):
                self.assertEqual(self.search(EXAMPLE, 2025, "Tereza Nvotova", crew, shortcut=shortcut),
                                 (score, True))

    def test_missing_director_credit_is_not_a_conflict(self):
        for shortcut, score in [(True, 100), (False, 60)]:
            for crew in [[], [{"job": "Writer", "name": "Other Person"}], [director("")]]:
                with self.subTest(shortcut=shortcut, crew=crew):
                    self.assertEqual(self.search(EXAMPLE, 2025, "Tereza Nvotova", crew, shortcut=shortcut),
                                     (score, True))

    def test_no_director_needs_no_details(self):
        for shortcut, score in [(True, 100), (False, 70)]:
            with self.subTest(shortcut=shortcut):
                self.assertEqual(self.search(EXAMPLE, 2025, None, [], shortcut=shortcut), (score, True))

    def test_veto_does_not_promote_the_runner_up(self):
        first = {"id": 1, "title": "Example", "release_date": "2025-01-01"}
        second = {"id": 2, "title": "Another Example", "release_date": "2024-01-01"}
        country = {"production_countries": [{"name": "France"}]}
        credits = {1: [director("Caio Omena")], 2: [director("Tereza Nvotová")]}
        with patch.object(reconcile, "search_tmdb_api", side_effect=[[], [], [], [second, first]]), \
             patch.object(reconcile, "get_movie_details", side_effect=lambda i: (country, {"crew": credits[i]})):
            rows = reconcile.search_tmdb("Example", 2025, "Tereza Nvotova", "France")
        self.assertEqual([(r["id"], r["score"], r["match"]) for r in rows],
                         [("1", 80, False), ("2", 70, False)])
