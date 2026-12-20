import unittest

from filevisor.structural_constraints import compose_structural_constraints


class StructuralConstraintTests(unittest.TestCase):
    def test_consistent_source_bound_constraints(self):
        receipt = compose_structural_constraints(
            source_id="a" * 64, revision_id="b" * 64,
            locator={"range_start": 0, "range_end": 15},
            coefficients=[[1, 1], [1, -1]], rhs=[3, 1],
        )
        data = receipt.to_dict()
        self.assertTrue(data["consistent"])
        self.assertEqual(data["coefficient_rank"], 2)
        self.assertEqual(len(data["constraint_digest"]), 64)
        self.assertEqual(data["source_id"], "a" * 64)

    def test_inconsistent_constraints_retain_contradiction_witness(self):
        receipt = compose_structural_constraints(
            source_id="a" * 64, revision_id="b" * 64,
            locator={"range_start": 10, "range_end": 20},
            coefficients=[[1, 0], [0, 1], [1, 1]], rhs=[0, 0, 1],
        )
        self.assertFalse(receipt.consistent)
        self.assertEqual(receipt.coefficient_rank, 2)
        self.assertEqual(receipt.augmented_rank, 3)
        self.assertIsNotNone(receipt.contradiction_witness)

    def test_revision_and_locator_are_part_of_evidence_identity(self):
        first = compose_structural_constraints(
            source_id="a" * 64, revision_id="b" * 64,
            locator={"range_start": 0, "range_end": 4},
            coefficients=[[1]], rhs=[1],
        )
        second = compose_structural_constraints(
            source_id="a" * 64, revision_id="c" * 64,
            locator={"range_start": 0, "range_end": 4},
            coefficients=[[1]], rhs=[1],
        )
        self.assertNotEqual(first.revision_id, second.revision_id)
        self.assertEqual(first.constraint_digest, second.constraint_digest)

    def test_invalid_source_identity_rejected(self):
        with self.assertRaises(ValueError):
            compose_structural_constraints(
                source_id="not-a-digest", revision_id="b" * 64,
                locator={}, coefficients=[[1]], rhs=[1],
            )


if __name__ == "__main__":
    unittest.main()
