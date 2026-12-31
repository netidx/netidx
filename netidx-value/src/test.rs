use crate::{
    Map, PBytes, Typ, ValError, Value, abstract_type::Abstract, array::ValArray,
};
use anyhow::{Result, anyhow};
use arcstr::{ArcStr, literal};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use enumflags2::BitFlags;
use rust_decimal::Decimal;
use std::{
    fmt::Debug,
    ops::Bound,
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};
use triomphe::Arc;

#[test]
fn value_typ_discriminants() {
    for t in BitFlags::<Typ>::all().iter() {
        match t {
            Typ::U8 => assert_eq!(t as u64, Value::U8(42).discriminant()),
            Typ::I8 => assert_eq!(t as u64, Value::I8(42).discriminant()),
            Typ::U16 => assert_eq!(t as u64, Value::U16(42).discriminant()),
            Typ::I16 => assert_eq!(t as u64, Value::I16(42).discriminant()),
            Typ::U32 => assert_eq!(t as u64, Value::U32(42).discriminant()),
            Typ::V32 => assert_eq!(t as u64, Value::V32(42).discriminant()),
            Typ::I32 => assert_eq!(t as u64, Value::I32(42).discriminant()),
            Typ::Z32 => assert_eq!(t as u64, Value::Z32(42).discriminant()),
            Typ::U64 => assert_eq!(t as u64, Value::U64(42).discriminant()),
            Typ::V64 => assert_eq!(t as u64, Value::V64(42).discriminant()),
            Typ::I64 => assert_eq!(t as u64, Value::I64(42).discriminant()),
            Typ::Z64 => assert_eq!(t as u64, Value::Z64(42).discriminant()),
            Typ::F32 => assert_eq!(t as u64, Value::F32(42.).discriminant()),
            Typ::F64 => assert_eq!(t as u64, Value::F64(42.).discriminant()),
            Typ::Decimal => {
                assert_eq!(
                    t as u64,
                    Value::Decimal(Arc::new(Decimal::MIN)).discriminant()
                )
            }
            Typ::DateTime => {
                assert_eq!(
                    t as u64,
                    Value::DateTime(Arc::new(DateTime::<Utc>::MIN_UTC)).discriminant()
                )
            }
            Typ::Duration => assert_eq!(
                t as u64,
                Value::Duration(Arc::new(Duration::from_secs(42))).discriminant()
            ),
            Typ::Bool => assert_eq!(t as u64, Value::Bool(true).discriminant()),
            Typ::Null => assert_eq!(t as u64, Value::Null.discriminant()),
            Typ::String => {
                assert_eq!(t as u64, Value::String(literal!("42")).discriminant())
            }
            Typ::Bytes => {
                assert_eq!(t as u64, Value::Bytes(Bytes::new().into()).discriminant())
            }
            Typ::Error => {
                assert_eq!(t as u64, Value::error(literal!("42")).discriminant())
            }
            Typ::Array => assert_eq!(t as u64, Value::Array([].into()).discriminant()),
            Typ::Map => assert_eq!(t as u64, Value::Map(Map::new()).discriminant()),
            Typ::Abstract => {
                assert_eq!(t as u64, Value::Abstract(Abstract::default()).discriminant())
            }
        }
    }
    // did you add a new value type, make sure you add a corresponding
    // Typ, this is here to trip when you do
    match Value::Bool(true) {
        Value::U8(_) => (),
        Value::I8(_) => (),
        Value::U16(_) => (),
        Value::I16(_) => (),
        Value::U32(_) => (),
        Value::V32(_) => (),
        Value::I32(_) => (),
        Value::Z32(_) => (),
        Value::U64(_) => (),
        Value::V64(_) => (),
        Value::I64(_) => (),
        Value::Z64(_) => (),
        Value::F32(_) => (),
        Value::F64(_) => (),
        Value::Decimal(_) => (),
        Value::DateTime(_) => (),
        Value::Duration(_) => (),
        Value::Bool(_) => (),
        Value::Null => (),
        Value::String(_) => (),
        Value::Bytes(_) => (),
        Value::Error(_) => (),
        Value::Array(_) => (),
        Value::Map(_) => (),
        Value::Abstract(_) => (),
    }
}

fn test_array(s: &[usize], b: (Bound<usize>, Bound<usize>)) -> Result<usize> {
    catch_unwind(AssertUnwindSafe(|| s[b].len())).map_err(|e| anyhow!("{e:?}"))
}

fn test_array_model(a: &ValArray, len: usize) {
    let model = vec![0; len];
    macro_rules! check {
        ($f:expr) => {
            for i in 0..=len + 1 {
                let b = $f(i);
                let ss = a.subslice(b);
                let rs = test_array(&model, b);
                match (&ss, &rs) {
                    (Err(_), Err(_)) => (),
                    (Ok(ss), Ok(len)) => assert_eq!(ss.len(), *len),
                    (_, _) => panic!(
                        "differ at {b:?} {} vs {}",
                        match ss {
                            Err(e) => format!("Err({e:?})"),
                            Ok(_) => format!("Ok"),
                        },
                        match rs {
                            Err(e) => format!("Err({e:?})"),
                            Ok(_) => format!("Ok"),
                        }
                    ),
                }
            }
        };
    }
    check!(|_| (Bound::Unbounded, Bound::Unbounded));
    check!(|i| (Bound::Unbounded, Bound::Included(i)));
    check!(|i| (Bound::Unbounded, Bound::Excluded(i)));
    check!(|i| (Bound::Included(i), Bound::Unbounded));
    check!(|i| (Bound::Included(i / 2), Bound::Included(i)));
    check!(|i| (Bound::Included(i / 2), Bound::Excluded(i)));
    check!(|i| (Bound::Excluded(i), Bound::Unbounded));
    check!(|i| (Bound::Excluded(i / 2), Bound::Included(i)));
    check!(|i| (Bound::Excluded(i / 2), Bound::Excluded(i)));
}

#[test]
fn array_subslicing() -> Result<()> {
    let a = (0..1000).into_iter().map(|i| Value::U64(i as u64));
    let a = ValArray::from_iter_exact(a);
    assert_eq!(a.len(), 1000);
    test_array_model(&a, 1000);
    for (i, v) in a.iter().enumerate() {
        assert_eq!(v, &Value::U64(i as u64))
    }
    let a0 = a.subslice(100..200)?;
    assert_eq!(a0.len(), 100);
    test_array_model(&a0, 100);
    for (i, v) in a0.iter().enumerate() {
        assert_eq!(v, &Value::U64((100 + i) as u64));
    }
    let a1 = a0.subslice(10..20)?;
    assert_eq!(a1.len(), 10);
    test_array_model(&a1, 10);
    for (i, v) in a1.iter().enumerate() {
        assert_eq!(v, &Value::U64((110 + i) as u64));
    }
    let a2 = a1.subslice(5..)?;
    assert_eq!(a2.len(), 5);
    test_array_model(&a2, 5);
    for (i, v) in a2.iter().enumerate() {
        assert_eq!(v, &Value::U64((115 + i) as u64));
    }
    Ok(())
}

fn get_as_unchecked<T: Debug + PartialEq>(v: Value, expected: &T) {
    assert_eq!(unsafe { v.get_as_unchecked::<T>() }, expected)
}

#[test]
fn get_unchecked() {
    get_as_unchecked::<u8>(Value::U8(42), &42);
    get_as_unchecked::<i8>(Value::I8(42), &42);
    get_as_unchecked::<u16>(Value::U16(42), &42);
    get_as_unchecked::<i16>(Value::I16(42), &42);
    get_as_unchecked::<u32>(Value::U32(42), &42);
    get_as_unchecked::<i32>(Value::I32(42), &42);
    get_as_unchecked::<u64>(Value::U64(42), &42);
    get_as_unchecked::<i64>(Value::I64(42), &42);
    get_as_unchecked::<f32>(Value::F32(42.), &42.);
    get_as_unchecked::<f64>(Value::F64(42.), &42.);
    get_as_unchecked::<bool>(Value::Bool(true), &true);
    {
        let s = literal!("hello world");
        get_as_unchecked::<ArcStr>(Value::String(s.clone()), &s);
    }
    {
        let pb = PBytes::new(Bytes::from("12345"));
        get_as_unchecked::<PBytes>(Value::Bytes(pb.clone()), &pb);
    }
    {
        let v = Arc::new(Value::I64(42));
        let e = ValError::from(v);
        get_as_unchecked::<ValError>(Value::Error(e.clone()), &e)
    }
    {
        let a = ValArray::from_iter_exact([Value::I16(42)].into_iter());
        get_as_unchecked::<ValArray>(Value::Array(a.clone()), &a);
    }
    {
        let m = Map::new();
        get_as_unchecked::<Map>(Value::Map(m.clone()), &m)
    }
    {
        let d = Arc::new(Decimal::from(42));
        get_as_unchecked::<Arc<Decimal>>(Value::Decimal(d.clone()), &d)
    }
    {
        let now = Arc::new(Utc::now());
        get_as_unchecked::<Arc<DateTime<Utc>>>(Value::DateTime(now.clone()), &now);
    }
    {
        let dur = Arc::new(Duration::MAX);
        get_as_unchecked::<Arc<Duration>>(Value::Duration(dur.clone()), &dur)
    }
    {
        let a = Abstract::default();
        get_as_unchecked::<Abstract>(Value::Abstract(a.clone()), &a)
    }
}

#[test]
fn valarray_get_unchecked() {
    // f64s
    let a = ValArray::from_iter_exact(
        [Value::F64(1.0), Value::F64(2.5), Value::F64(-3.25)].into_iter(),
    );
    assert_eq!(unsafe { a.get_unchecked::<f64>(0) }, 1.0);
    assert_eq!(unsafe { a.get_unchecked::<f64>(1) }, 2.5);
    assert_eq!(unsafe { a.get_unchecked::<f64>(2) }, -3.25);
    // i64s — same offset, different reinterpret
    let a = ValArray::from_iter_exact(
        [Value::I64(7), Value::I64(-9), Value::I64(i64::MAX)].into_iter(),
    );
    assert_eq!(unsafe { a.get_unchecked::<i64>(0) }, 7);
    assert_eq!(unsafe { a.get_unchecked::<i64>(1) }, -9);
    assert_eq!(unsafe { a.get_unchecked::<i64>(2) }, i64::MAX);
    // bool: stored at offset 8 as u8; reinterpreting as bool is well-defined
    // for the values 0/1 the Bool variant carries.
    let a = ValArray::from_iter_exact(
        [Value::Bool(true), Value::Bool(false), Value::Bool(true)].into_iter(),
    );
    assert!(unsafe { a.get_unchecked::<bool>(0) });
    assert!(!unsafe { a.get_unchecked::<bool>(1) });
    assert!(unsafe { a.get_unchecked::<bool>(2) });
}

#[test]
fn arith_no_panics() {
    // operator impls: wrapping for +/-/*, checked for //%
    // div by zero returns Error, not panic
    assert!(matches!(Value::I64(1) / Value::I64(0), Value::Error(_)));
    assert!(matches!(Value::U32(1) / Value::U32(0), Value::Error(_)));
    assert!(matches!(Value::I64(1) % Value::I64(0), Value::Error(_)));
    assert!(matches!(Value::U8(1) % Value::U8(0), Value::Error(_)));

    // wrapping: overflow wraps around
    assert_eq!(Value::I64(i64::MAX) + Value::I64(1), Value::I64(i64::MIN));
    assert_eq!(Value::U32(0) - Value::U32(1), Value::U32(u32::MAX));
    assert_eq!(Value::I8(i8::MAX) * Value::I8(2), Value::I8(-2));

    // normal operations
    assert_eq!(Value::I64(10) + Value::I64(20), Value::I64(30));
    assert_eq!(Value::I64(10) - Value::I64(3), Value::I64(7));
    assert_eq!(Value::I64(10) * Value::I64(3), Value::I64(30));
    assert_eq!(Value::I64(10) / Value::I64(3), Value::I64(3));
    assert_eq!(Value::I64(10) % Value::I64(3), Value::I64(1));
    assert_eq!(Value::F64(1.0) / Value::F64(0.0), Value::F64(f64::INFINITY));

    // decimal div by zero
    let d0 = Value::Decimal(Arc::new(Decimal::from(1)));
    let d1 = Value::Decimal(Arc::new(Decimal::from(0)));
    assert!(matches!(d0 / d1, Value::Error(_)));

    // string "0" as divisor (transitive via parse)
    assert!(matches!(Value::I64(1) / Value::String("0".into()), Value::Error(_)));

    // bool false as divisor (coerced to U32(0))
    assert!(matches!(Value::I64(1) / Value::Bool(false), Value::Error(_)));

    // duration edge cases
    let d = Value::Duration(Arc::new(Duration::from_secs(10)));
    assert!(matches!(d.clone() / Value::U32(0), Value::Error(_)));
    assert!(matches!(d.clone() * Value::I64(-1), Value::Error(_)));
    // Unchecked duration subtraction SATURATES to zero on underflow:
    // durations are unsigned, so a negative result isn't representable,
    // and erroring here diverged between the node-walk and cranelift
    // backends (graphix #176). The checked form (`checked_sub` / `-?`)
    // still reports the underflow — see `checked_methods`.
    assert_eq!(
        d.clone() - d.clone() - d.clone(),
        Value::Duration(Arc::new(Duration::from_secs(0)))
    );
    let big = Value::Duration(Arc::new(Duration::MAX));
    assert!(matches!(big.clone() + big.clone(), Value::Error(_)));

    // Unchecked datetime ± duration SATURATES to the datetime range on
    // overflow: chrono's own operators panic, and the panic aborts when
    // it unwinds through a cranelift frame (soak jul08g crash 3). A
    // duration too large for chrono::Duration saturates the same way.
    let dt = Value::DateTime(Arc::new(DateTime::<Utc>::from_timestamp(0, 0).unwrap()));
    let huge = Value::Duration(Arc::new(Duration::from_secs(9999999999999)));
    assert_eq!(
        dt.clone() - huge.clone(),
        Value::DateTime(Arc::new(DateTime::<Utc>::MIN_UTC))
    );
    assert_eq!(
        dt.clone() + huge.clone(),
        Value::DateTime(Arc::new(DateTime::<Utc>::MAX_UTC))
    );
    assert_eq!(
        dt.clone() + Value::Duration(Arc::new(Duration::MAX)),
        Value::DateTime(Arc::new(DateTime::<Utc>::MAX_UTC))
    );
    // in-range datetime arithmetic still works
    let day = Value::Duration(Arc::new(Duration::from_secs(86400)));
    assert_eq!(
        dt.clone() + day.clone(),
        Value::DateTime(Arc::new(DateTime::<Utc>::from_timestamp(86400, 0).unwrap()))
    );
}

#[test]
fn checked_methods() {
    // checked: overflow returns Error
    assert!(matches!(Value::I64(i64::MAX).checked_add(Value::I64(1)), Value::Error(_)));
    assert!(matches!(Value::U32(0).checked_sub(Value::U32(1)), Value::Error(_)));
    assert!(matches!(Value::I8(i8::MAX).checked_mul(Value::I8(2)), Value::Error(_)));

    // checked div by zero
    assert!(matches!(Value::I64(1).checked_div(Value::I64(0)), Value::Error(_)));
    assert!(matches!(Value::U8(1).checked_rem(Value::U8(0)), Value::Error(_)));

    // checked: normal operations succeed
    assert_eq!(Value::I64(10).checked_add(Value::I64(20)), Value::I64(30));
    assert_eq!(Value::I64(10).checked_sub(Value::I64(3)), Value::I64(7));
    assert_eq!(Value::I64(10).checked_mul(Value::I64(3)), Value::I64(30));
    assert_eq!(Value::I64(10).checked_div(Value::I64(3)), Value::I64(3));
    assert_eq!(Value::I64(10).checked_rem(Value::I64(3)), Value::I64(1));

    // float: same behavior (no overflow concept)
    assert_eq!(Value::F64(1.0).checked_div(Value::F64(0.0)), Value::F64(f64::INFINITY));

    // decimal checked
    let d0 = Value::Decimal(Arc::new(Decimal::from(1)));
    let d1 = Value::Decimal(Arc::new(Decimal::from(0)));
    assert!(matches!(d0.checked_div(d1), Value::Error(_)));

    // checked duration subtraction REPORTS underflow as an Error —
    // unlike unchecked `-`, which saturates to zero (see
    // `arith_no_panics`). This is the distinction the `-?` operator
    // gives you.
    let dur = Value::Duration(Arc::new(Duration::from_secs(10)));
    assert!(matches!(
        dur.clone().checked_sub(dur.clone()).checked_sub(dur.clone()),
        Value::Error(_)
    ));

    // checked datetime ± duration REPORTS range overflow as an Error —
    // unlike unchecked + and -, which saturate (see `arith_no_panics`)
    let dt = Value::DateTime(Arc::new(DateTime::<Utc>::from_timestamp(0, 0).unwrap()));
    let huge = Value::Duration(Arc::new(Duration::from_secs(9999999999999)));
    assert!(matches!(dt.clone().checked_sub(huge.clone()), Value::Error(_)));
    assert!(matches!(dt.clone().checked_add(huge.clone()), Value::Error(_)));
    let day = Value::Duration(Arc::new(Duration::from_secs(86400)));
    assert_eq!(
        dt.clone().checked_add(day),
        Value::DateTime(Arc::new(DateTime::<Utc>::from_timestamp(86400, 0).unwrap()))
    );

    // cross-type checked
    assert!(matches!(Value::I64(i64::MAX).checked_add(Value::I32(1)), Value::Error(_)));
}

#[test]
fn cast_datetime_to_float_preserves_subseconds() {
    // The old code added `timestamp_nanos_opt()? / 1_000_000_000` — integer
    // division that recovered the whole seconds and DOUBLE-COUNTED them, and
    // returned None for dates past ~2262 (nanos-since-epoch overflows i64).
    // The fix adds only the sub-second fraction via `timestamp_subsec_nanos`.
    let dt = Value::DateTime(Arc::new(
        DateTime::<Utc>::from_timestamp(1, 500_000_000).unwrap(),
    ));
    assert_eq!(dt.clone().cast(Typ::F64), Some(Value::F64(1.5)));
    assert_eq!(dt.cast(Typ::F32), Some(Value::F32(1.5)));

    // Sub-epoch: chrono stores floor-seconds with a non-negative subsec, so
    // -1.5s is (secs -2, nanos 5e8) and must still read back as -1.5.
    let neg = Value::DateTime(Arc::new(
        DateTime::<Utc>::from_timestamp(-2, 500_000_000).unwrap(),
    ));
    assert_eq!(neg.cast(Typ::F64), Some(Value::F64(-1.5)));

    // A date past 2262 (whole nanos-since-epoch overflows i64) — the old
    // `timestamp_nanos_opt()?` returned None here; now it converts.
    let far = Value::DateTime(Arc::new(
        DateTime::<Utc>::from_timestamp(10_000_000_000, 0).unwrap(),
    ));
    assert_eq!(far.cast(Typ::F64), Some(Value::F64(10_000_000_000.0)));
}

#[test]
fn cast_to_duration_never_panics() {
    // `Duration::from_secs_f64` panics on negative / non-finite / overflowing
    // seconds; casting must fail to None instead (durations are unsigned).
    // Reachable from e.g. `cast<duration>(-1)`.
    for v in [
        Value::I64(-1),
        Value::I32(-5),
        Value::Z64(-1),
        Value::F64(-1.0),
        Value::F64(f64::NAN),
        Value::F64(f64::INFINITY),
        Value::F64(f64::NEG_INFINITY),
        Value::F64(1e30),
        Value::U64(u64::MAX),
    ] {
        let got = catch_unwind(AssertUnwindSafe(|| v.clone().cast(Typ::Duration)));
        assert_eq!(got.ok(), Some(None), "{v:?} -> Duration must be None, not a panic");
    }
    // Valid non-negative finite values still convert.
    assert_eq!(
        Value::U32(5).cast(Typ::Duration),
        Some(Value::Duration(Arc::new(Duration::from_secs(5))))
    );
    assert_eq!(
        Value::F64(1.5).cast(Typ::Duration),
        Some(Value::Duration(Arc::new(Duration::from_secs_f64(1.5))))
    );
}

#[test]
fn cast_float_to_datetime_preserves_fraction_and_guards() {
    // Inverse of the DateTime -> float cast: the fraction survives, so
    // f64 -> DateTime -> f64 round-trips (old code hard-coded nanos = 0).
    let v = Value::F64(1.5).cast(Typ::DateTime).unwrap();
    assert_eq!(
        v,
        Value::DateTime(Arc::new(
            DateTime::<Utc>::from_timestamp(1, 500_000_000).unwrap()
        ))
    );
    assert_eq!(v.cast(Typ::F64), Some(Value::F64(1.5)));

    // Sub-epoch floors (not truncate-toward-zero): -1.5s == (secs -2, 5e8ns).
    let n = Value::F64(-1.5).cast(Typ::DateTime).unwrap();
    assert_eq!(
        n,
        Value::DateTime(Arc::new(
            DateTime::<Utc>::from_timestamp(-2, 500_000_000).unwrap()
        ))
    );
    assert_eq!(n.cast(Typ::F64), Some(Value::F64(-1.5)));

    // Non-finite and out-of-range map to None, not a bogus epoch / wrapped date.
    assert_eq!(Value::F64(f64::NAN).cast(Typ::DateTime), None);
    assert_eq!(Value::F64(f64::INFINITY).cast(Typ::DateTime), None);
    assert_eq!(Value::U64(u64::MAX).cast(Typ::DateTime), None);

    // Integer sources still cast to a whole-second DateTime.
    assert_eq!(
        Value::I64(5).cast(Typ::DateTime),
        Some(Value::DateTime(Arc::new(DateTime::<Utc>::from_timestamp(5, 0).unwrap())))
    );
}

#[test]
fn cast_to_bool_does_not_narrow_through_i64() {
    // Truthiness is "> 0", but the old `$v as i64 > 0` narrowed first, so
    // high-bit u64 values and sub-integer fractions wrongly read false.
    assert_eq!(Value::U64(u64::MAX).cast(Typ::Bool), Some(Value::Bool(true)));
    assert_eq!(Value::U64(1u64 << 63).cast(Typ::Bool), Some(Value::Bool(true)));
    assert_eq!(Value::F64(0.5).cast(Typ::Bool), Some(Value::Bool(true)));
    assert_eq!(Value::F32(0.5).cast(Typ::Bool), Some(Value::Bool(true)));
    // The "> 0" convention is preserved: zero and negatives are false.
    assert_eq!(Value::U64(0).cast(Typ::Bool), Some(Value::Bool(false)));
    assert_eq!(Value::I64(-1).cast(Typ::Bool), Some(Value::Bool(false)));
    assert_eq!(Value::F64(-0.5).cast(Typ::Bool), Some(Value::Bool(false)));
    assert_eq!(Value::I64(5).cast(Typ::Bool), Some(Value::Bool(true)));
}

#[test]
fn cast_duration_to_int_guards_overflow() {
    // Out-of-range durations are None (matching the DateTime arm), never a
    // silently wrapped or sign-flipped integer.
    let big = Value::Duration(Arc::new(Duration::from_secs(5_000_000_000)));
    assert_eq!(big.clone().cast(Typ::U32), None); // would wrap to 705_032_704
    assert_eq!(big.clone().cast(Typ::I32), None); // would sign-flip negative
    assert_eq!(big.cast(Typ::U64), Some(Value::U64(5_000_000_000)));
    let huge = Value::Duration(Arc::new(Duration::new(u64::MAX, 0)));
    assert_eq!(huge.clone().cast(Typ::I64), None); // would read as -1
    assert_eq!(huge.cast(Typ::U64), Some(Value::U64(u64::MAX)));
    // In-range still converts.
    let ok = Value::Duration(Arc::new(Duration::from_secs(10)));
    assert_eq!(ok.cast(Typ::U32), Some(Value::U32(10)));
}

#[test]
fn cast_error_to_error_is_identity() {
    let e = Value::error("boom");
    assert_eq!(e.clone().cast(Typ::Error), Some(e));
}

fn deep_array(n: usize) -> Value {
    let mut v = Value::I64(42);
    for _ in 0..n {
        v = Value::Array(ValArray::from_iter_exact([v].into_iter()));
    }
    v
}

fn deep_map(n: usize) -> Value {
    let mut v = Value::I64(42);
    for _ in 0..n {
        let m = Map::new().insert(Value::I64(0), v).0;
        v = Value::Map(m);
    }
    v
}

fn deep_error(n: usize) -> Value {
    let mut v = Value::I64(42);
    for _ in 0..n {
        v = Value::Error(v.into());
    }
    v
}

fn deep_mixed(n: usize) -> Value {
    let mut v = Value::I64(42);
    for i in 0..n {
        v = match i % 3 {
            0 => Value::Array(ValArray::from_iter_exact([v].into_iter())),
            1 => Value::Map(Map::new().insert(Value::I64(0), v).0),
            2 => Value::Error(v.into()),
            _ => unreachable!(),
        };
    }
    v
}

// Every recursive Value operation must handle ARBITRARY nesting depth
// without overflowing the thread stack: a cons-style recursive ADT's
// nesting depth is its LENGTH, so ~100k-deep values arise from
// perfectly reasonable programs (and `decode` receives depth from the
// WIRE — a hostile peer must not be able to crash the process). Drop
// is iterative for errors and guarded in ValArrayBase::drop and
// chunkmap's Node::drop; hash/eq/cmp/Display/Pack/flatten are iterative
// (op.rs, print.rs, the lib.rs Pack impl). 200k levels on a 1MiB
// stack — the recursive versions overflowed well under 20k.
#[test]
fn deep_value_operations_bounded_stack() {
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| {
            use std::hash::Hash;
            const N: usize = 200_000;
            let mut flattened = deep_array(N).flatten();
            assert_eq!(flattened.next(), Some(Value::I64(42)));
            assert_eq!(flattened.next(), None);
            for v in [deep_array(N), deep_map(N), deep_error(N), deep_mixed(N)] {
                // hash
                let mut h = std::collections::hash_map::DefaultHasher::new();
                v.hash(&mut h);
                // eq / cmp (a clone shares structure but the walk is
                // still structural — full depth)
                let w = v.clone();
                assert_eq!(v, w);
                assert_eq!(v.cmp(&w), std::cmp::Ordering::Equal);
                // Display to a sink
                use std::fmt::Write;
                struct Sink(usize);
                impl Write for Sink {
                    fn write_str(&mut self, s: &str) -> std::fmt::Result {
                        self.0 += s.len();
                        Ok(())
                    }
                }
                let mut sink = Sink(0);
                write!(&mut sink, "{}", v).unwrap();
                assert!(sink.0 > N);
                // Pack roundtrip
                use netidx_core::pack::Pack;
                let mut buf = bytes::BytesMut::with_capacity(v.encoded_len());
                v.encode(&mut buf).unwrap();
                let decoded = Value::decode(&mut buf).unwrap();
                assert_eq!(v, decoded);
                drop(decoded);
                drop(w);
                // the last reference: the full re-entrant drop
                drop(v);
            }
        })
        .expect("spawn")
        .join()
        .expect("a deep-value operation overflowed the stack");
}

// A deeply nested value dropped by a TLS destructor DURING THREAD
// TEARDOWN. The drop guard (array.rs — and chunkmap's twin, for the
// Map levels) must keep working there: DROP_DEPTH is a const-init
// no-destructor TLS (accessible while other TLS destructors run) and
// the deferred queue is a global — a TLS queue's own destructor could
// run before SLOT's, and the old fallback for that case recursed
// unbounded and overflowed the stack, aborting the process.
#[test]
fn deep_value_drop_at_thread_teardown() {
    use std::cell::RefCell;
    std::thread_local! {
        static SLOT: RefCell<Option<Value>> = RefCell::new(None);
    }
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| {
            SLOT.with(|s| assert!(s.borrow().is_none()));
            let v = Value::Array([deep_error(200_000), deep_mixed(200_000)].into());
            SLOT.with(|s| *s.borrow_mut() = Some(v));
            // dropped by SLOT's TLS destructor after thread exit
        })
        .expect("spawn")
        .join()
        .expect("teardown drop of a deep value overflowed the stack");
}

#[test]
fn valerror_is_pointer_sized_and_stops_at_shared_arcs() {
    assert_eq!(std::mem::size_of::<ValError>(), std::mem::size_of::<Arc<Value>>());
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| {
            let Value::Error(e) = deep_error(200_000) else { unreachable!() };
            let Value::Error(next) = &*e else { unreachable!() };
            let shared = next.clone();
            drop(e);
            drop(shared);
        })
        .expect("spawn")
        .join()
        .expect("shared deep error drop overflowed the stack");
}

/// Duration literals take every unit from nanoseconds to years, and a
/// duration prints in the largest unit that measures it exactly — so
/// `duration_of` answers for its units alone: another suffix is no
/// duration, never a panic.
#[test]
fn duration_of_knows_its_units() {
    use crate::parser::duration_of;
    assert_eq!(duration_of("7", "µs"), Some(Duration::from_micros(7)));
    assert_eq!(duration_of("1", "y"), Some(Duration::from_secs(31_557_600)));
    for unit in ["min", "w", "S", "", "sec"] {
        assert_eq!(duration_of("1", unit), None, "{unit}");
    }
}

/// A duration's count is read exactly whatever its digits and exponent:
/// zeros past any width, an exponent past i64's range, a rounding decided
/// by the digit just under a nanosecond however many follow it.
#[test]
fn duration_of_reads_any_digits_and_exponent() {
    use crate::parser::duration_of;
    let ns = Duration::from_nanos;
    let max_secs = "18446744073709551615";
    for (n, unit, want) in [
        ("1.0000000000000000000000000000000000000000", "s", Some(ns(1_000_000_000))),
        ("0000000000000000000000000000000000000000002.", "ns", Some(ns(2))),
        ("1e-99999999999999999999", "s", Some(Duration::ZERO)),
        ("1.e-9223372036854775808", "s", Some(Duration::ZERO)),
        ("0.e-9223372036854775808", "s", Some(Duration::ZERO)),
        ("1.5e-9223372036854775807", "y", Some(Duration::ZERO)),
        ("1e99999999999999999999", "s", None),
        ("0e99999999999999999999", "s", Some(Duration::ZERO)),
        ("-0.e99999999999999999999", "s", Some(Duration::ZERO)),
        ("1.e9223372036854775807", "ns", None),
        ("0.49999999999999999999999999999999999999999999", "ns", Some(Duration::ZERO)),
        ("0.50000000000000000000000000000000000000000000", "ns", Some(ns(1))),
        ("2.4999999999999999999999999999999999999999999e-9", "s", Some(ns(2))),
        ("1.5e-15", "M", Some(ns(4))),
        ("1.2e-15", "M", Some(ns(3))),
        ("1e-6", "y", Some(ns(31_557_600_000))),
        (&format!("{max_secs}.9999999994999999999999999999"), "s", Some(Duration::MAX)),
        (&format!("{max_secs}.9999999995"), "s", None),
        (&format!("{max_secs}000000000e-9"), "s", Some(Duration::new(u64::MAX, 0))),
        ("-1e-99999999999999999999", "s", None),
        ("1e1x", "s", None),
    ] {
        assert_eq!(duration_of(n, unit), want, "{n}{unit}");
    }
    let long = format!("1.{}", "0".repeat(100_000));
    assert_eq!(duration_of(&long, "s"), Some(ns(1_000_000_000)));
    for (text, want) in [
        ("duration:1.e-9223372036854775808s", Duration::ZERO),
        ("duration:1.0000000000000000000000000000000000000000s", ns(1_000_000_000)),
    ] {
        assert_eq!(text.parse::<Value>().unwrap(), Value::Duration(Arc::new(want)));
    }
}

/// each form here round-trips through the parser and the printer.
#[test]
fn duration_units_round_trip() {
    let secs = |s: f64| Value::Duration(Arc::new(Duration::from_secs_f64(s)));
    for (text, want, printed) in [
        ("duration:250.ns", 250e-9, "250.ns"),
        ("duration:7.us", 7e-6, "7.us"),
        ("duration:7.µs", 7e-6, "7.us"),
        ("duration:500.ms", 0.5, "500.ms"),
        ("duration:1.5s", 1.5, "1.5s"),
        ("duration:90.s", 90., "90.s"),
        ("duration:30.m", 1800., "30.m"),
        ("duration:1800.s", 1800., "30.m"),
        ("duration:2.h", 7200., "2.h"),
        ("duration:1.5h", 5400., "90.m"),
        ("duration:3.d", 259200., "3.d"),
        ("duration:1.M", 2630016., "1.M"),
        ("duration:2.y", 63115200., "2.y"),
        ("duration:0.s", 0., "0.s"),
    ] {
        let v: Value = text.parse().unwrap_or_else(|e| panic!("{text}: {e}"));
        assert_eq!(v, secs(want), "{text}");
        let typed = format!("{}", v);
        assert_eq!(typed, format!("duration:{printed}"), "{text} printed");
        let back: Value = typed.parse().unwrap();
        assert_eq!(back, v, "{text} round trip");
    }
    // the count is read exactly: no float stands between the literal and
    // the duration, at any size
    let exact = |d: Duration| Value::Duration(Arc::new(d));
    for (text, want, printed) in [
        (
            "duration:10000000.000000001s",
            Duration::new(10_000_000, 1),
            "10000000.000000001s",
        ),
        ("duration:1.5e3ms", Duration::new(1, 500_000_000), "1.5s"),
        ("duration:2.5ns", Duration::new(0, 3), "3.ns"),
        ("duration:0.4ns", Duration::ZERO, "0.s"),
        (
            "duration:18446744073709551615.999999999s",
            Duration::MAX,
            "18446744073709551615.999999999s",
        ),
    ] {
        let v: Value = text.parse().unwrap_or_else(|e| panic!("{text}: {e}"));
        assert_eq!(v, exact(want), "{text}");
        assert_eq!(format!("{v}"), format!("duration:{printed}"), "{text} printed");
        assert_eq!(format!("{v}").parse::<Value>().unwrap(), v, "{text} round trip");
    }
    assert!("duration:18446744073709551616.s".parse::<Value>().is_err());
    assert!("duration:3.w".parse::<Value>().is_err());
    // a count no Duration holds is refused, never a panic
    for text in ["duration:-1.s", "duration:-0.5ms", "duration:1e300.y", "duration:inf.s"]
    {
        assert!(text.parse::<Value>().is_err(), "{text}");
    }
}

#[test]
fn small_ints_keep_their_width() {
    assert_eq!(Value::from(7u8), Value::U8(7));
    assert_eq!(Value::from(-7i8), Value::I8(-7));
    assert_eq!(Value::from(300u16), Value::U16(300));
    assert_eq!(Value::from(-300i16), Value::I16(-300));
    assert_eq!(Value::U16(300).get_as::<u32>(), Some(300));
    assert_eq!(Value::I8(-7).get_as::<i64>(), Some(-7));
    assert_eq!(Value::I16(-300).cast_to::<i64>().unwrap(), -300);
    assert_eq!(Value::U8(7).cast_to::<u16>().unwrap(), 7);
    assert!(Value::U16(300).cast_to::<u8>().is_err());
}

#[test]
fn abstract_ord_across_types() {
    use bytes::{Buf, BufMut};
    use netidx_core::pack::{Pack, PackError};
    use std::cmp::Ordering;
    use uuid::Uuid;
    macro_rules! newtype {
        ($name:ident) => {
            #[derive(Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
            struct $name(i64);
            impl Pack for $name {
                fn encoded_len(&self) -> usize {
                    Pack::encoded_len(&self.0)
                }
                fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
                    Pack::encode(&self.0, buf)
                }
                fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
                    Ok($name(Pack::decode(buf)?))
                }
            }
        };
    }
    newtype!(A);
    newtype!(B);
    let a = Abstract::register::<A>(Uuid::from_u128(0x4f1d_a1c0_0001)).unwrap();
    let b = Abstract::register::<B>(Uuid::from_u128(0x4f1d_a1c0_0002)).unwrap();
    let (va, vb) = (a.wrap(A(1)), b.wrap(B(0)));
    assert_ne!(va.cmp(&vb), Ordering::Equal);
    assert_eq!(va.cmp(&vb), vb.cmp(&va).reverse());
    assert_ne!(va, vb);
    assert_eq!(a.wrap(A(1)).cmp(&a.wrap(A(2))), Ordering::Less);
    assert_eq!(a.wrap(A(3)), a.wrap(A(3)));
}

/// An abstract value is used through a trait its type registered, by
/// code that does not know the type: one made before the registration,
/// one decoded from its packed form, and none of a type that registered
/// nothing or of a `dyn` type that differs by an auto trait.
#[test]
fn abstract_as_registered_trait_object() {
    use bytes::{Buf, BufMut};
    use netidx_core::pack::{Pack, PackError};
    use std::any::TypeId;
    use uuid::Uuid;
    macro_rules! newtype {
        ($name:ident) => {
            #[derive(Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
            struct $name(i64);
            impl Pack for $name {
                fn encoded_len(&self) -> usize {
                    Pack::encoded_len(&self.0)
                }
                fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
                    Pack::encode(&self.0, buf)
                }
                fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
                    Ok($name(Pack::decode(buf)?))
                }
            }
        };
    }
    trait Scaled {
        fn scaled(&self, by: i64) -> i64;
    }
    trait Named {
        fn name(&self) -> &'static str;
    }
    newtype!(Seen);
    newtype!(Plain);
    impl Scaled for Seen {
        fn scaled(&self, by: i64) -> i64 {
            self.0 * by
        }
    }
    impl Named for Seen {
        fn name(&self) -> &'static str {
            "seen"
        }
    }
    let (seen_id, plain_id) =
        (Uuid::from_u128(0x4f1d_a1c0_0101), Uuid::from_u128(0x4f1d_a1c0_0102));
    let seen = Abstract::register::<Seen>(seen_id).unwrap();
    let plain = Abstract::register::<Plain>(plain_id).unwrap();
    let abs = |v: Value| match v {
        Value::Abstract(a) => a,
        v => panic!("not abstract: {v:?}"),
    };
    let early = abs(seen.wrap(Seen(2)));
    assert!(early.as_dyn::<dyn Scaled>().is_none());
    assert!(!Abstract::has_trait(seen_id, TypeId::of::<dyn Scaled>()));
    seen.register_trait::<dyn Scaled>(|s| s);
    seen.register_trait::<dyn Scaled>(|s| s);
    seen.register_trait::<dyn Named>(|s| s);
    assert_eq!(early.as_dyn::<dyn Scaled>().map(|s| s.scaled(10)), Some(20));
    assert_eq!(early.as_dyn::<dyn Named>().map(|n| n.name()), Some("seen"));
    assert!(early.as_dyn::<dyn Scaled + Send + Sync>().is_none());
    let decoded: Abstract =
        Pack::decode(&mut &*netidx_core::utils::pack(&abs(seen.wrap(Seen(7)))).unwrap())
            .unwrap();
    assert_eq!(decoded.as_dyn::<dyn Scaled>().map(|s| s.scaled(3)), Some(21));
    assert!(abs(plain.wrap(Plain(1))).as_dyn::<dyn Scaled>().is_none());
    assert!(Abstract::default().as_dyn::<dyn Scaled>().is_none());
    assert!(Abstract::has_trait(seen_id, TypeId::of::<dyn Scaled>()));
    assert!(Abstract::has_trait(seen_id, TypeId::of::<dyn Named>()));
    assert!(!Abstract::has_trait(plain_id, TypeId::of::<dyn Scaled>()));
    assert!(!Abstract::has_trait(
        Uuid::from_u128(0x4f1d_a1c0_01ff),
        TypeId::of::<dyn Scaled>()
    ));
    let again = Abstract::register::<Seen>(seen_id).unwrap();
    assert_eq!(
        abs(again.wrap(Seen(4))).as_dyn::<dyn Scaled>().map(|s| s.scaled(2)),
        Some(8)
    );
}

/// `==` holds every NaN equal and -0.0 equal to 0.0, so a hash set of
/// values holds one of each.
#[test]
fn equal_floats_hash_alike() {
    use std::hash::{BuildHasher, BuildHasherDefault};
    let h = |v: Value| {
        BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default()
            .hash_one(v)
    };
    let neg_nan = f64::from_bits(f64::NAN.to_bits() | (1 << 63));
    assert_eq!(Value::F64(0.0), Value::F64(-0.0));
    assert_eq!(h(Value::F64(0.0)), h(Value::F64(-0.0)));
    assert_eq!(h(Value::F64(f64::NAN)), h(Value::F64(neg_nan)));
    assert_eq!(h(Value::F32(0.0)), h(Value::F32(-0.0)));
    assert_eq!(h(Value::F32(f32::NAN)), h(Value::F32(-f32::NAN)));
}

/// What JSON and TOML carry for a datetime and for bytes casts back.
#[test]
fn text_formats_cast_back() {
    let d = Value::String(arcstr::literal!("2020-01-02T03:04:05Z")).cast(Typ::DateTime);
    assert_eq!(
        d,
        Some(Value::DateTime(Arc::new(
            chrono::TimeZone::with_ymd_and_hms(&Utc, 2020, 1, 2, 3, 4, 5).unwrap()
        )))
    );
    let b = Value::Array([Value::I64(1), Value::I64(255)].into()).cast(Typ::Bytes);
    assert_eq!(b, Some(Value::Bytes(PBytes::new(bytes::Bytes::from(vec![1u8, 255])))));
    assert_eq!(Value::Array([Value::I64(256)].into()).cast(Typ::Bytes), None);
}

/// Maps of different lengths compare as their sorted entries do: pair by
/// pair from the smallest key, the length breaking a tie.
#[test]
fn map_ord_pairs_from_the_front() {
    let map = |ks: &[i64]| {
        Value::Map(Map::from_iter(ks.iter().map(|k| (Value::I64(*k), Value::Null))))
    };
    let entries = |ks: &[i64]| {
        let mut ks = ks.to_vec();
        ks.sort();
        ks.iter().map(|k| (*k, ())).collect::<Vec<_>>()
    };
    let cases: [&[i64]; 7] = [&[], &[1], &[2], &[1, 5], &[1, 2], &[1, 2, 3], &[0, 9, 10]];
    for a in cases {
        for b in cases {
            assert_eq!(map(a).cmp(&map(b)), entries(a).cmp(&entries(b)), "{a:?} {b:?}");
        }
    }
}

/// Nested container headers each claiming more than the input holds,
/// together if not alone, are refused before anything is reserved.
#[test]
fn nested_claims_are_bounded_by_the_input() {
    use bytes::BufMut;
    use netidx_core::pack::{Pack, PackError, encode_varint};
    let mut buf = bytes::BytesMut::new();
    for _ in 0..10_000 {
        buf.put_u8(19);
        encode_varint(1_000, &mut buf);
    }
    buf.put_u8(16);
    match Value::decode(&mut buf.freeze()) {
        Err(PackError::TooBig) => (),
        r => panic!("{r:?}"),
    }
}

/// A `%s` precision that ends inside a multibyte char cuts before it.
#[test]
fn printf_precision_cuts_at_a_char_boundary() {
    let mut out = String::new();
    let hearts = Value::String(literal!("💖💖💖💖"));
    crate::print::printf(
        &mut out,
        "%.3s|%.5s|%.*s|",
        &[hearts.clone(), hearts.clone(), Value::I64(9), hearts],
    )
    .unwrap();
    assert_eq!(out, "|💖|💖💖|");
}

/// Numbers of different types order by value, exactly, ties by type, NaN
/// below every number, and every number before every other kind.
#[test]
fn mixed_numbers_order_by_value() {
    use rust_decimal::Decimal;
    use std::{cmp::Ordering::*, str::FromStr};
    let dec = |s: &str| Value::Decimal(triomphe::Arc::new(Decimal::from_str(s).unwrap()));
    let two53 = 9007199254740992i64;
    let cases = [
        (Value::I64(3), Value::F64(2.5), Greater),
        (Value::I64(1), Value::F64(1.5), Less),
        (Value::I64(-1), Value::F64(-0.5), Less),
        (Value::I64(two53 + 1), Value::F64(two53 as f64), Greater),
        (Value::I64(two53 - 1), Value::F64(two53 as f64), Less),
        (Value::U64(u64::MAX), Value::F64(1.8e19), Greater),
        (Value::I64(i64::MIN), Value::F64(-9.3e18), Greater),
        (Value::I64(i64::MIN), Value::F64(-9.2e18), Less),
        (Value::U64(u64::MAX), Value::I64(i64::MAX), Greater),
        (Value::I64(i64::MAX), Value::F64(f64::INFINITY), Less),
        (Value::I64(i64::MIN), Value::F64(f64::NEG_INFINITY), Greater),
        (Value::F64(f64::NAN), Value::I64(i64::MIN), Less),
        (Value::F64(f64::NAN), dec("-1"), Less),
        (dec("0.1"), Value::F64(0.1), Less),
        (dec("1.5"), Value::I64(1), Greater),
        (dec("-2.25"), Value::F32(-2.0), Less),
        (Value::F32(0.5), Value::F64(0.75), Less),
        (Value::I64(3), Value::F64(3.0), Value::I64(3).cmp(&Value::I64(3)).then(Less)),
        (Value::U8(200), Value::I64(-5), Greater),
        (dec("1e20"), Value::Bool(false), Less),
        (Value::F64(f64::NAN), Value::Null, Less),
    ];
    for (a, b, want) in cases.iter() {
        assert_eq!(a.cmp(b), *want, "{a:?} vs {b:?}");
        assert_eq!(b.cmp(a), want.reverse(), "{b:?} vs {a:?}");
    }
    // one value, two types: never Equal, so the order agrees with ==
    assert_ne!(Value::I64(3).cmp(&Value::F64(3.0)), Equal);
    let mut xs =
        vec![Value::I64(3), Value::F64(2.5), Value::I64(1), Value::F64(0.5), dec("1.25")];
    xs.sort();
    assert_eq!(
        xs,
        vec![Value::F64(0.5), Value::I64(1), dec("1.25"), Value::F64(2.5), Value::I64(3)]
    );
}

/// Numbers of every kind in one exact order: a float against a decimal
/// is compared as the binary fraction it is, never rounded to the
/// decimal's precision.
#[test]
fn mixed_numbers_order_exactly() {
    use crate::Num::{self, *};
    let dec = |s: &str| -> Num { Dec(s.parse::<Decimal>().unwrap()) };
    // ascending, each strictly below the next
    let ascending = [
        Float(f64::NAN),
        Float(f64::NEG_INFINITY),
        Float(-1e30),
        dec("-79228162514264337593543950335"),
        Int(-3),
        Float(-0.1),
        dec("-0.1000000000000000055511151231"),
        dec("-0.1"),
        Int(0),
        Float(5e-324),
        dec("0.0000000000000000000000000001"),
        dec("0.1"),
        dec("0.10000000000000000001"),
        dec("0.1000000000000000055511151231"),
        Float(0.1),
        dec("0.1000000000000000055511151232"),
        dec("0.5000000000000000000000000001"),
        Int(9007199254740993),
        dec("9007199254740993.25"),
        Float(9007199254740994.0),
        dec("79228162514264337593543950335"),
        Float(1e30),
        Int(i128::MAX),
        Float(f64::INFINITY),
    ];
    for (i, a) in ascending.iter().enumerate() {
        for (j, b) in ascending.iter().enumerate() {
            assert_eq!(a.cmp(b), i.cmp(&j), "{a:?} against {b:?}");
        }
    }
    assert_eq!(Int(1), dec("1.000"));
    assert_eq!(Int(1), Float(1.0));
    assert_eq!(dec("0.5"), Float(0.5));
    assert_eq!(dec("-0.5"), Float(-0.5));
    assert_eq!(Float(f64::NAN), Float(f64::NAN));
    // and Value orders by it: a float above a decimal that rounds to it
    let (f, d) = (
        Value::F64(0.1),
        Value::Decimal(Arc::new(
            "0.1000000000000000055511151231".parse::<Decimal>().unwrap(),
        )),
    );
    assert_eq!(f.cmp(&d), std::cmp::Ordering::Greater);
    assert_eq!(d.cmp(&f), std::cmp::Ordering::Less);
}

/// Overwriting any heap-backed `Value` through `Clone::clone_from` (including
/// `slice::fill` and `Vec::clone_from`) drops the old value even when the
/// source is a `Copy` variant, and stays sound if `Drop` panics.
#[test]
fn clone_from_drops_heap_values() {
    use bytes::{Buf, BufMut};
    use netidx_core::pack::{Pack, PackError};
    use std::{
        cmp::Ordering,
        hash::{Hash, Hasher},
        sync::atomic::{AtomicUsize, Ordering as AtomicOrd},
    };
    use uuid::Uuid;

    #[derive(Debug)]
    struct DropGuard {
        id: u64,
        drops: Arc<AtomicUsize>,
        panic: bool,
    }
    impl PartialEq for DropGuard {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }
    impl Eq for DropGuard {}
    impl PartialOrd for DropGuard {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for DropGuard {
        fn cmp(&self, other: &Self) -> Ordering {
            self.id.cmp(&other.id)
        }
    }
    impl Hash for DropGuard {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.id.hash(state);
        }
    }
    impl Drop for DropGuard {
        fn drop(&mut self) {
            self.drops.fetch_add(1, AtomicOrd::SeqCst);
            if self.panic {
                panic!("drop guard panic");
            }
        }
    }
    impl Pack for DropGuard {
        fn encoded_len(&self) -> usize {
            Pack::encoded_len(&self.id)
        }
        fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
            Pack::encode(&self.id, buf)
        }
        fn decode(_buf: &mut impl Buf) -> Result<Self, PackError> {
            Err(PackError::InvalidFormat)
        }
    }

    let wrapper =
        Abstract::register::<DropGuard>(Uuid::from_u128(0x4f1d_a1c0_0201)).unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let guard =
        |id: u64| wrapper.wrap(DropGuard { id, drops: drops.clone(), panic: false });

    // Every heap-backed variant overwritten with a Copy variant via clone_from.
    let s = ArcStr::from("heap-backed-string");
    let mut v = Value::String(s.clone());
    assert_eq!(ArcStr::strong_count(&s), Some(2));
    v.clone_from(&Value::Null);
    assert_eq!(v, Value::Null);
    assert_eq!(ArcStr::strong_count(&s), Some(1));

    let b = Bytes::from(vec![1u8, 2, 3, 4]);
    let mut v = Value::Bytes(PBytes::from(b.clone()));
    assert!(!b.is_unique());
    v.clone_from(&Value::I64(7));
    assert_eq!(v, Value::I64(7));
    assert!(b.is_unique());

    let dec = Arc::new(Decimal::from(12345));
    let mut v = Value::Decimal(dec.clone());
    assert_eq!(Arc::strong_count(&dec), 2);
    v.clone_from(&Value::Null);
    assert_eq!(v, Value::Null);
    assert_eq!(Arc::strong_count(&dec), 1);

    let dt = Arc::new(DateTime::<Utc>::MIN_UTC);
    let mut v = Value::DateTime(dt.clone());
    assert_eq!(Arc::strong_count(&dt), 2);
    v.clone_from(&Value::Bool(true));
    assert_eq!(v, Value::Bool(true));
    assert_eq!(Arc::strong_count(&dt), 1);

    let dur = Arc::new(Duration::from_secs(9));
    let mut v = Value::Duration(dur.clone());
    assert_eq!(Arc::strong_count(&dur), 2);
    v.clone_from(&Value::F64(1.5));
    assert_eq!(v, Value::F64(1.5));
    assert_eq!(Arc::strong_count(&dur), 1);

    // Abstract, Error, Array, and Map containing DropGuard via direct clone_from,
    // slice::fill, and Vec::clone_from.
    let mut v = guard(1);
    v.clone_from(&Value::Null);
    assert_eq!(v, Value::Null);
    assert_eq!(drops.load(AtomicOrd::SeqCst), 1);

    let mut v = Value::Error(ValError::new(guard(2)));
    v.clone_from(&Value::U32(3));
    assert_eq!(v, Value::U32(3));
    assert_eq!(drops.load(AtomicOrd::SeqCst), 2);

    let mut slots = vec![
        guard(3),
        Value::Array(ValArray::from_iter_exact([guard(4)].into_iter())),
        Value::Map(Map::from_iter([(guard(5), guard(6))])),
        Value::Error(ValError::new(guard(7))),
    ];
    slots.fill(Value::Null);
    assert!(slots.iter().all(|v| *v == Value::Null));
    assert_eq!(drops.load(AtomicOrd::SeqCst), 7);

    let mut dst = vec![guard(8), guard(9)];
    let src = vec![Value::I64(10), Value::Bool(false)];
    dst.clone_from(&src);
    assert_eq!(dst, src);
    assert_eq!(drops.load(AtomicOrd::SeqCst), 9);

    // Copy -> Copy, Copy -> Heap, and Heap -> Heap paths.
    let mut v = Value::I64(1);
    v.clone_from(&Value::I64(2));
    assert_eq!(v, Value::I64(2));
    v.clone_from(&Value::String(s.clone()));
    assert_eq!(v, Value::String(s.clone()));
    assert_eq!(ArcStr::strong_count(&s), Some(2));
    v.clone_from(&guard(10));
    assert_eq!(ArcStr::strong_count(&s), Some(1));
    v.clone_from(&Value::Null);
    assert_eq!(drops.load(AtomicOrd::SeqCst), 10);

    // A panicking Drop during clone_from leaves *self valid and never double-drops.
    let mut panicky =
        wrapper.wrap(DropGuard { id: 11, drops: drops.clone(), panic: true });
    let res = catch_unwind(AssertUnwindSafe(|| {
        panicky.clone_from(&Value::Null);
    }));
    assert!(res.is_err());
    assert_eq!(panicky, Value::Null);
    assert_eq!(drops.load(AtomicOrd::SeqCst), 11);
    drop(panicky);
    assert_eq!(drops.load(AtomicOrd::SeqCst), 11);
}
