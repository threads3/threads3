import unittest

from wordfreq import top_words


class Hidden(unittest.TestCase):
    def test_all(self):
        self.assertEqual(top_words("", 3), [])
        self.assertEqual(top_words("b a b a c", 2), [("a", 2), ("b", 2)])
        self.assertEqual(top_words("Hello, hello! HELLO? world.", 2), [("hello", 3), ("world", 1)])
        self.assertEqual(top_words("don't stop, don't", 1), [("don't", 2)])
        self.assertEqual(top_words("x y z", 10), [("x", 1), ("y", 1), ("z", 1)])


if __name__ == "__main__":
    unittest.main()
