import os
import tempfile
import unittest

from zfs_peer_log import Peer, Refused


class Recovery(unittest.TestCase):
    def test_cut_and_replay(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "peer.db")
            old = Peer(path)
            old.initialize(7)
            a, b = b"a" * 4096, b"b" * 4096
            self.assertEqual(old.append(7, 1, 0, a), 1)
            self.assertEqual(old.append(7, 1, 0, a), 1)
            with self.assertRaises(Refused):
                old.append(7, 1, 0, b)
            with self.assertRaises(Refused):
                old.append(7, 3, 0, b)
            old.append(7, 2, 4096, b)
            standby = Peer(path)
            cut = standby.fence(7, 8)
            self.assertEqual(cut, 2)
            with self.assertRaises(Refused):
                old.append(7, 3, 0, b)
            image = bytearray(8192)
            with self.assertRaises(Refused):
                standby.replay(8, 1, image)
            standby.replay(8, cut, image)
            self.assertEqual(image, a + b)
            standby.append(8, 3, 0, b)
            Peer(path).replay(8, 3, image)
            self.assertEqual(image, b + b)


if __name__ == "__main__":
    unittest.main()
