import unittest

from wordfreq import top_words


class TopWords(unittest.TestCase):
    def test_case_insensitive(self):
        self.assertEqual(top_words("Go go GO stop", 1), [("go", 3)])


if __name__ == "__main__":
    unittest.main()
