//! Exact nonnegative quantities for the rendered owner sizing check.

use std::{cmp::Ordering, iter};

const MAX_QUANTITY: u128 = i64::MAX as u128;
const MAX_LITERAL: usize = 128;

/// A decimal significand times 10^shift. Digits run from least to most
/// significant with both ends nonzero. Zero has no digits and shift zero.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Quantity {
    digits: Vec<u8>,
    shift: i32,
}

impl Quantity {
    pub(super) fn parse(raw: &str) -> Result<Self, String> {
        let invalid = || format!("invalid quantity {raw:?}");
        if raw.len() > MAX_LITERAL || !raw.is_ascii() {
            return Err(invalid());
        }
        let text = raw.strip_prefix('+').unwrap_or(raw);
        let suffix_start = text
            .bytes()
            .position(|b| !b.is_ascii_digit() && b != b'.')
            .unwrap_or(text.len());
        let (number, suffix) = text.split_at(suffix_start);
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid());
        }
        let (exponent, multiplier): (i32, u64) = match suffix {
            "n" => (-9, 1),
            "u" => (-6, 1),
            "m" => (-3, 1),
            "" => (0, 1),
            "k" => (3, 1),
            "M" => (6, 1),
            "G" => (9, 1),
            "T" => (12, 1),
            "P" => (15, 1),
            "E" => (18, 1),
            "Ki" => (0, 1 << 10),
            "Mi" => (0, 1 << 20),
            "Gi" => (0, 1 << 30),
            "Ti" => (0, 1 << 40),
            "Pi" => (0, 1 << 50),
            "Ei" => (0, 1 << 60),
            _ => {
                if let Some(exponent) = explicit_exponent(suffix) {
                    (exponent, 1)
                } else if suffix.bytes().all(|b| b.is_ascii_alphabetic()) {
                    return Err(format!("invalid quantity suffix {suffix:?}"));
                } else {
                    return Err(invalid());
                }
            }
        };

        let mut digits: Vec<_> = whole
            .bytes()
            .chain(fraction.bytes())
            .rev()
            .map(|b| b - b'0')
            .collect();
        if multiplier != 1 {
            // A digit times at most 2^60 plus carry fits in u64.
            let mut carry = 0;
            for digit in &mut digits {
                let product = u64::from(*digit) * multiplier + carry;
                *digit = (product % 10) as u8;
                carry = product / 10;
            }
            while carry != 0 {
                digits.push((carry % 10) as u8);
                carry /= 10;
            }
        }
        let quantity = Self::normalize(digits, exponent - fraction.len() as i32);
        if quantity > Self::integer(MAX_QUANTITY) {
            return Err(format!("quantity {raw:?} exceeds signed 64-bit range"));
        }
        Ok(quantity)
    }

    pub(super) fn integer(n: u128) -> Self {
        Self::normalize(n.to_string().bytes().rev().map(|b| b - b'0').collect(), 0)
    }

    /// Round up to bytes or millicores. Callers round parsed quantities, whose
    /// signed 64-bit limit places the scaled result well inside u128.
    pub(super) fn ceil(&self, scale: u32) -> u128 {
        let shift = self.shift
            + match scale {
                1 => 0,
                1000 => 3,
                _ => panic!("unsupported quantity scale"),
            };
        if self.digits.is_empty() {
            return 0;
        }
        let width = (self.digits.len() as i32 + shift).max(0) as usize;
        let whole = self
            .digits
            .iter()
            .rev()
            .copied()
            .chain(iter::repeat(0))
            .take(width)
            .try_fold(0u128, |acc, digit| {
                acc.checked_mul(10)?.checked_add(u128::from(digit))
            })
            .expect("rounded quantity fits u128");
        whole
            .checked_add(u128::from(shift < 0))
            .expect("rounded quantity fits u128")
    }

    /// Add an integer threshold or quota while preserving any fraction.
    pub(super) fn plus(&self, extra: u128) -> Self {
        if extra == 0 {
            return self.clone();
        }
        let right = Self::integer(extra);
        if self.digits.is_empty() {
            return right;
        }
        let shift = self.shift.min(right.shift);
        let left_pad = (self.shift - shift) as usize;
        let right_pad = (right.shift - shift) as usize;
        let width = (self.digits.len() + left_pad).max(right.digits.len() + right_pad);
        let left = iter::repeat_n(0, left_pad)
            .chain(self.digits.iter().copied())
            .chain(iter::repeat(0));
        let right = iter::repeat_n(0, right_pad)
            .chain(right.digits)
            .chain(iter::repeat(0));
        let mut sum = Vec::with_capacity(width + 1);
        let mut carry = 0;
        for (a, b) in left.zip(right).take(width) {
            let digit = a + b + carry;
            sum.push(digit % 10);
            carry = digit / 10;
        }
        if carry != 0 {
            sum.push(carry);
        }
        Self::normalize(sum, shift)
    }

    fn normalize(mut digits: Vec<u8>, shift: i32) -> Self {
        let Some(last) = digits.iter().rposition(|&digit| digit != 0) else {
            return Self {
                digits: Vec::new(),
                shift: 0,
            };
        };
        digits.truncate(last + 1);
        let first = digits.iter().take_while(|&&digit| digit == 0).count();
        digits.drain(..first);
        Self {
            digits,
            shift: shift + first as i32,
        }
    }
}

impl Ord for Quantity {
    fn cmp(&self, other: &Self) -> Ordering {
        self.digits
            .is_empty()
            .cmp(&other.digits.is_empty())
            .reverse()
            .then_with(|| {
                (self.digits.len() as i32 + self.shift)
                    .cmp(&(other.digits.len() as i32 + other.shift))
            })
            // At the same magnitude, missing low digits are zeros. A longer
            // matching prefix is larger because normalization removes low zeros.
            .then_with(|| self.digits.iter().rev().cmp(other.digits.iter().rev()))
    }
}

impl PartialOrd for Quantity {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn explicit_exponent(suffix: &str) -> Option<i32> {
    let signed = suffix.strip_prefix(['e', 'E'])?;
    let digits = signed.strip_prefix(['+', '-']).unwrap_or(signed);
    if !(1..=3).contains(&digits.len()) || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    signed.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Quantity {
        Quantity::parse(text).unwrap_or_else(|error| panic!("{text:?}: {error}"))
    }

    #[test]
    fn accepts_legacy_decimal_and_binary_syntax_exactly() {
        for (literal, equivalent) in [
            ("+.250", "250m"),
            ("+001.", "1"),
            (".25m", "0.00025"),
            ("2n", "2e-009"),
            ("2u", "2e-6"),
            ("2k", "2E+003"),
            ("128e6", "128M"),
            ("2G", "2e+9"),
            ("2T", "2e12"),
            ("2P", "2e15"),
            ("1.5E", "15e17"),
            ("0.1Ki", "102.4"),
            ("0.5Mi", "524288"),
            ("1.5Gi", "1610612736"),
            ("1Ti", "1099511627776"),
            ("1Pi", "1125899906842624"),
            (".5Ei", "576460752303423488"),
        ] {
            assert_eq!(parse(literal), parse(equivalent), "{literal}");
        }
    }

    #[test]
    fn rejects_invalid_syntax_and_enforces_literal_length() {
        for literal in [
            "", "+", "-0", "-250m", "++1", ".", "1..0", "1.2.3", "1_000", "１２", "1\n", "1\0",
            "NaN", "2GB", "1K", "true", "250 m", "1e", "1e-", "1e+-2", "1e0000", "1e+1000",
        ] {
            assert!(Quantity::parse(literal).is_err(), "accepted {literal:?}");
        }
        let smallest = format!("0.{}1", "0".repeat(125));
        assert_eq!(smallest.len(), MAX_LITERAL);
        assert_eq!(parse(&smallest), parse("1e-126"));
        assert!(Quantity::parse(&format!("+{smallest}")).is_err());
    }

    #[test]
    fn exact_bounds_and_order_survive_extreme_shifts() {
        let max = Quantity::integer(MAX_QUANTITY);
        assert_eq!(parse("9.223372036854775807E"), max);
        assert_eq!(parse("9223372036854775807.000000000"), max);
        assert!(parse("9223372036854775806.99999999999999999999999999") < max);
        for over in [
            "9223372036854775807.00000000000000001",
            "9223372036854775808",
            "8Ei",
            "1e+999",
        ] {
            assert!(
                Quantity::parse(over)
                    .unwrap_err()
                    .contains("exceeds signed 64-bit range")
            );
        }
        let near_binary = parse("7.999999999999999999Ei");
        assert_eq!(near_binary, parse("9223372036854775806.847078495393153024"));
        assert!(near_binary < max);
        let zero = Quantity::integer(0);
        for literal in ["+000.0E+999", ".0000e-999", "0Ei", "0."] {
            assert_eq!(parse(literal), zero);
        }
        assert!(zero < parse("1e-999"));
        assert!(parse("1e-999") < parse("1e-998"));
        assert!(parse("9.999") < parse("10"));
    }

    #[test]
    fn rounding_preserves_unrounded_comparisons() {
        assert_eq!(parse("0").ceil(1000), 0);
        assert_eq!(parse("1e-999").ceil(1), 1);
        assert_eq!(parse("1e-999").ceil(1000), 1);
        assert_eq!(parse("0.1Ki").ceil(1), 103);
        assert_eq!(parse("0.1Ki").ceil(1000), 102400);
        assert_eq!(parse(".002").ceil(1000), 2);
        assert_eq!(parse(".0020000000000000000000000001").ceil(1000), 3);
        assert_eq!(
            Quantity::integer(MAX_QUANTITY).ceil(1000),
            9_223_372_036_854_775_807_000
        );
        assert_eq!(Quantity::integer(u128::MAX).ceil(1), u128::MAX);
        let high = parse("250.5m");
        let low = parse("0.2504");
        assert!(high > low);
        assert_eq!(high.ceil(1000), low.ceil(1000));
    }

    #[test]
    fn integer_addition_keeps_fractional_headroom_and_carries() {
        assert_eq!(parse("0").plus(u128::MAX), Quantity::integer(u128::MAX));
        assert_eq!(parse("1e-999").plus(0), parse("1e-999"));
        assert_eq!(parse(".125").plus(32), parse("32.125"));
        assert_eq!(parse("999.9").plus(1), parse("1000.9"));
        assert_eq!(parse("1000").plus(9000), parse("10000"));
        assert!(parse("42") < parse("1e-999").plus(42));
        assert!(parse("1e-999").plus(42) < parse("42.00000000000001"));
        assert!(parse("1e-999").plus(u128::MAX) > Quantity::integer(u128::MAX));
        assert!(Quantity::integer(u128::MAX).plus(1) > Quantity::integer(u128::MAX));
        let quota = 1_073_741_824;
        assert_eq!(
            parse("1073741824.01").cmp(&parse(".01").plus(quota)),
            Ordering::Equal
        );
        assert_eq!(parse("1073741824.01").ceil(1) - quota, 1);
    }
}
