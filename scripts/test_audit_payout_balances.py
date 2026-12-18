import hashlib
import unittest
from audit_payout_balances import ALPHABET, address_problem, payout_cap, payout_threshold


def encode(raw):
    number = int.from_bytes(raw, "big")
    result = ""
    while number:
        number, rem = divmod(number, 58)
        result = ALPHABET[rem] + result
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + result


class AddressAuditTests(unittest.TestCase):
    def test_minimum_above_recipient_or_sweep_cap(self):
        self.assertIsNone(payout_cap({"payout_max_total_per_tick": 0}))
        self.assertEqual(payout_cap({"payout_max_per_recipient": 3}), 300_000_000)
        cap = payout_cap({"payout_max_per_recipient": 7, "payout_max_total_per_tick": 4})
        self.assertEqual(cap, 400_000_000)
        row = {"address": "miner", "pending": 600_000_000, "chosen_minimum": 500_000_000}
        self.assertEqual(payout_threshold(row, 1, 500_000_000, cap), "minimum_above_cap")
        self.assertEqual(payout_threshold(row, 1, 500_000_000, None), "eligible")
        row["chosen_minimum"] = cap
        self.assertEqual(payout_threshold(row, 1, 500_000_000, cap), "eligible")
        row["address"] = "memo:account"
        self.assertEqual(payout_threshold(row, 1, 500_000_000, cap), "minimum_above_cap")
        row["pending"] = 100
        self.assertEqual(payout_threshold(row, 1, 500_000_000, cap), "below_minimum")

    def test_checksum_does_not_make_invalid_keys_payable(self):
        payload = b"\xff" * 64
        checksum = hashlib.sha3_256(b"blocknet_stealth_address_checksumblocknet_mainnet" + payload).digest()[:4]
        self.assertEqual(address_problem(encode(payload + checksum), lambda _: False), "invalid spend public key")
        self.assertIsNone(address_problem(encode(payload + checksum), lambda _: True))
        calls = iter([True, False])
        self.assertEqual(address_problem(encode(payload + checksum), lambda _: next(calls)), "invalid view public key")

    def test_rejects_wrong_network_and_malformed_addresses(self):
        self.assertEqual(address_problem("not-an-address", lambda _: True), "invalid base58")
        self.assertEqual(address_problem("111", lambda _: True), "unsupported address length")
        payload = b"\xff" * 64
        checksum = hashlib.sha3_256(b"blocknet_stealth_address_checksumblocknet_testnet" + payload).digest()[:4]
        self.assertEqual(address_problem(encode(payload + checksum), lambda _: True), "invalid mainnet checksum")


if __name__ == "__main__":
    unittest.main()
