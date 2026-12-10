import unittest
from investments.money import DomainError
from investments.declaration_inputs import declaration_inputs

class DeclarationInputsTests(unittest.TestCase):
    def test_amount_representation_is_bounded_before_formatting(self):
        from unittest.mock import patch
        # Spy prevents even the reviewed million-place example from allocating.
        for key in ('prior_loss', 'domestic_pit', 'domestic_levy'):
            for value in ('0e-1000000', '-0e-1000000', '0e+1000000', '-0e+1000000',
                          '1e-25', '0e25', '0.' + '0' * 60, '1' * 65):
                with self.subTest(key=key, value=value), patch('investments.declaration_inputs.format', create=True) as formatter:
                    with self.assertRaises(DomainError) as caught:
                        declaration_inputs({'declaration_evidence': {key: value}})
                    self.assertEqual(caught.exception.field, key)
                    formatter.assert_not_called()

    def test_raw_amount_is_bounded_before_decimal_conversion(self):
        from unittest.mock import patch
        from decimal import Decimal
        with patch('investments.declaration_inputs.Decimal', wraps=Decimal) as convert:
            with self.assertRaises(DomainError):
                declaration_inputs({'declaration_evidence': {'prior_loss': '0' * 65}})
            convert.assert_not_called()

    def test_bounded_scientific_notation_preserves_exact_precision(self):
        for value, expected in [('1.234e2', '123.4'), ('1e-24', '0.' + '0' * 23 + '1'),
                                ('-0', '-0'), ('-0e-2', '-0.00'), ('999999999999999', '999999999999999')]:
            with self.subTest(value=value):
                _, evidence = declaration_inputs({'declaration_evidence': {'prior_loss': value}})
                self.assertEqual(evidence['prior_loss'], expected)

    def test_string_confirmation_rejected(self):
        with self.assertRaises(DomainError):
            declaration_inputs({'year':2026,'declaration_evidence':{'prior_loss_confirmed':'false'}})

    def test_unknown_differs_from_confirmed_zero(self):
        _, unknown = declaration_inputs({'year':2026})
        _, zero = declaration_inputs({'year':2026,'declaration_evidence':{'domestic_withholding_confirmed':True,'domestic_pit':'0','domestic_levy':'0'}})
        self.assertNotIn('domestic_pit', unknown)
        self.assertEqual(zero['domestic_pit'],'0')

    def test_negative_and_nonfinite_rejected(self):
        for value in ['-1','NaN','Infinity',True,[]]:
            with self.subTest(value=value), self.assertRaises(DomainError):
                declaration_inputs({'year':2026,'declaration_evidence':{'domestic_pit':value}})

    def test_profile_aliases_are_consistent(self):
        profile,_=declaration_inputs({'year':2026,'profile':{'name':'Person','residency':'UA','tax_residence_confirmed':True,'report_type':'reporting','filling_by':'self','address':'Kyiv','tax_office':'Office'}})
        self.assertEqual(profile['full_name'],profile['name'])
        self.assertEqual(profile['tax_residence'],'UA')
        self.assertEqual(profile['residence_year'],2026)
        self.assertEqual(profile['filing_by'],profile['filling_by'])

    def test_client_identity_verification_not_trusted(self):
        _,e=declaration_inputs({'year':2026,'declaration_evidence':{'identity_verified':True,'legal_approval':True}})
        self.assertNotIn('identity_verified',e)
        self.assertNotIn('legal_approval',e)
