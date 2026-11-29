use crate::Value;
use ahash::AHashMap;
use anyhow::bail;
use bytes::{Buf, BufMut, Bytes};
use netidx_core::{
    pack::{Pack, PackError, len_wrapped_decode, len_wrapped_encode, len_wrapped_len},
    utils,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize, de, ser};
use smallvec::SmallVec;
use std::{
    any::{Any, TypeId},
    cmp::Ordering,
    collections::hash_map::Entry,
    fmt::{self, Debug, Formatter},
    hash::{Hash, Hasher},
    marker::PhantomData,
    result,
    sync::{Arc, LazyLock},
};
use uuid::Uuid;

type EncodedLenFn = Box<dyn Fn(&Abstract) -> usize + Send + Sync + 'static>;
type EncodeFn = Box<
    dyn Fn(&Abstract, &mut dyn BufMut) -> result::Result<(), PackError>
        + Send
        + Sync
        + 'static,
>;
type DecodeFn = Box<
    dyn Fn(&mut dyn Buf) -> result::Result<Box<dyn Any + Send + Sync>, PackError>
        + Send
        + Sync
        + 'static,
>;

type HashFn = Box<dyn Fn(&Abstract, &mut dyn Hasher) + Send + Sync + 'static>;

type EqFn = Box<dyn Fn(&Abstract, &Abstract) -> bool + Send + Sync + 'static>;

type OrdFn = Box<dyn Fn(&Abstract, &Abstract) -> Ordering + Send + Sync + 'static>;

type DebugFn =
    Box<dyn Fn(&Abstract, &mut Formatter) -> fmt::Result + Send + Sync + 'static>;

/// How a type is seen as the trait object `D`: the cast from an abstract's
/// payload, `None` if the payload is of another type.
struct Caster<D: ?Sized + 'static>(
    Box<dyn for<'a> Fn(&'a (dyn Any + Send + Sync)) -> Option<&'a D> + Send + Sync>,
);

// this is necessary because Pack is not object safe
struct AbstractVtable {
    tid: TypeId,
    encoded_len: EncodedLenFn,
    encode: EncodeFn,
    decode: DecodeFn,
    debug: DebugFn,
    hash: HashFn,
    eq: EqFn,
    ord: OrdFn,
    /// The trait objects the type registered, each a `Caster<D>` under the
    /// id of its `D`.
    traits: RwLock<SmallVec<[(TypeId, Arc<dyn Any + Send + Sync>); 2]>>,
}

impl AbstractVtable {
    fn new<T: Any + Debug + Pack + Hash + Eq + Ord + Send + Sync>() -> Self {
        AbstractVtable {
            tid: TypeId::of::<T>(),
            encoded_len: Box::new(|t| {
                let t = t.downcast_ref::<T>().unwrap();
                Pack::encoded_len(t)
            }),
            encode: Box::new(|t, mut buf| {
                let t = t.downcast_ref::<T>().unwrap();
                Pack::encode(t, &mut buf)
            }),
            decode: Box::new(|mut buf| {
                let t = T::decode(&mut buf)?;
                Ok(Box::new(t))
            }),
            debug: Box::new(|t, f| {
                let t = t.downcast_ref::<T>().unwrap();
                t.fmt(f)
            }),
            hash: Box::new(|t, mut hasher| {
                let t = t.downcast_ref::<T>().unwrap();
                t.hash(&mut hasher)
            }),
            eq: Box::new(|t0, t1| {
                let t0 = t0.downcast_ref::<T>();
                let t1 = t1.downcast_ref::<T>();
                t0 == t1
            }),
            ord: Box::new(|t0, t1| match t0.0.id.cmp(&t1.0.id) {
                Ordering::Equal => {
                    let t0 = t0.downcast_ref::<T>().unwrap();
                    let t1 = t1.downcast_ref::<T>().unwrap();
                    t0.cmp(t1)
                }
                o => o,
            }),
            traits: RwLock::new(SmallVec::new()),
        }
    }

    fn has_trait(&self, tr: TypeId) -> bool {
        self.traits.read().iter().any(|(t, _)| *t == tr)
    }
}

/// This is the type that will be decoded if we unpack an abstract
/// type that hasn't been registered. It preserves the original
/// payload of the type so if we end up forwarding this to another
/// program that does know this type, it will work.
#[derive(Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnknownAbstractType(Bytes);

impl Pack for UnknownAbstractType {
    fn encoded_len(&self) -> usize {
        self.0.len()
    }

    fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
        Ok(buf.put_slice(&self.0[..]))
    }

    fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
        // len_wrapped_encode passes us a limited view of the buffer,
        // since we are always the last thing in it we can just take
        // the whole thing.
        Ok(UnknownAbstractType(buf.copy_to_bytes(buf.remaining())))
    }
}

struct Registry {
    by_uuid: AHashMap<Uuid, Arc<AbstractVtable>>,
    by_tid: AHashMap<TypeId, Uuid>,
}

impl Registry {
    fn insert<T: Any + Debug + Pack + Hash + Eq + Ord + Send + Sync>(
        &mut self,
        id: Uuid,
    ) -> anyhow::Result<Arc<AbstractVtable>> {
        match self.by_uuid.entry(id) {
            Entry::Occupied(e) => {
                if e.get().tid != TypeId::of::<T>() {
                    bail!("attempt to register {id:?} with different types")
                }
                Ok(e.get().clone())
            }
            Entry::Vacant(e) => {
                match self.by_tid.entry(TypeId::of::<T>()) {
                    Entry::Vacant(e) => e.insert(id),
                    Entry::Occupied(_) => {
                        bail!("T registered multiple times with different ids")
                    }
                };
                let vt = Arc::new(AbstractVtable::new::<T>());
                e.insert(vt.clone());
                Ok(vt)
            }
        }
    }
}

/// This is the ID of UnknownAbstractType
pub static UNKNOWN_ID: Uuid = Uuid::from_bytes([
    195, 155, 41, 43, 251, 148, 70, 166, 129, 118, 150, 177, 94, 123, 235, 23,
]);

static REGISTRY: LazyLock<RwLock<Registry>> = LazyLock::new(|| {
    let mut reg = Registry { by_uuid: AHashMap::default(), by_tid: AHashMap::default() };
    reg.insert::<UnknownAbstractType>(UNKNOWN_ID).unwrap();
    RwLock::new(reg)
});

/// Wrap Ts as Abstracts
pub struct AbstractWrapper<T: Any + Debug + Pack + Hash + Eq + Ord + Send + Sync> {
    id: Uuid,
    vtable: Arc<AbstractVtable>,
    t: PhantomData<T>,
}

impl<T: Any + Debug + Pack + Hash + Eq + Ord + Send + Sync> AbstractWrapper<T> {
    /// Return the UUID that T is registered as
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Wrap T as an Abstract Value
    pub fn wrap(&self, t: T) -> Value {
        Value::Abstract(Abstract(Arc::new(AbstractInner {
            id: self.id,
            vtable: self.vtable.clone(),
            t: Box::new(t),
        })))
    }

    /// Register that T can be seen as the trait object `D`, a `dyn Tr`
    /// for a trait T implements. `cast` is the coercion, written `|t| t`.
    ///
    /// After this [`Abstract::as_dyn`] answers `D` for every abstract value
    /// holding a T, those made before it included, so code handed a
    /// `Value` can use it through `Tr` without knowing T.
    ///
    /// The key is the type `D` itself: `dyn Tr` and `dyn Tr + Send + Sync`
    /// are two types, so a trait should name the one its users share.
    /// Registering the same `D` again changes nothing. The registration is
    /// local to this process: nothing of it is packed.
    ///
    /// ```
    /// # use netidx_value::{Value, abstract_type::Abstract};
    /// # use netidx_core::pack::{Pack, PackError};
    /// # use bytes::{Buf, BufMut};
    /// # #[derive(Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
    /// # struct Meters(i64);
    /// # impl Pack for Meters {
    /// #     fn encoded_len(&self) -> usize { Pack::encoded_len(&self.0) }
    /// #     fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
    /// #         Pack::encode(&self.0, buf)
    /// #     }
    /// #     fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
    /// #         Ok(Meters(Pack::decode(buf)?))
    /// #     }
    /// # }
    /// trait Length {
    ///     fn millimeters(&self) -> i64;
    /// }
    ///
    /// impl Length for Meters {
    ///     fn millimeters(&self) -> i64 {
    ///         self.0 * 1000
    ///     }
    /// }
    ///
    /// let meters = Abstract::register::<Meters>(uuid::Uuid::from_u128(0x6d65_7465_7273)).unwrap();
    /// meters.register_trait::<dyn Length>(|m| m);
    /// let Value::Abstract(a) = meters.wrap(Meters(3)) else { unreachable!() };
    /// assert_eq!(a.as_dyn::<dyn Length>().map(|l| l.millimeters()), Some(3000));
    /// ```
    pub fn register_trait<D: ?Sized + 'static>(&self, cast: fn(&T) -> &D) {
        let tr = TypeId::of::<D>();
        let mut traits = self.vtable.traits.write();
        if traits.iter().all(|(t, _)| *t != tr) {
            let caster: Caster<D> =
                Caster(Box::new(move |t| t.downcast_ref::<T>().map(cast)));
            traits.push((tr, Arc::new(caster)))
        }
    }
}

struct AbstractInner {
    id: Uuid,
    vtable: Arc<AbstractVtable>,
    t: Box<dyn Any + Send + Sync>,
}

/// The abstract netidx value type
///
/// Any type implementing Any + Pack + Send + Sync can be wrapped in an Abstract
/// and published to netidx.
///
/// When a client reads an abstract value from netidx, it will look
/// to see if it has the same type registered (by UUID). If it does,
/// it will be able to decode the abstract type and use it. If it
/// does not, then a special type called UnknownAbstractType will
/// be substituted and the decode will not fail.
///
/// You may recover the original type by downcasting, which will fail
/// if the type isn't the one you expected.
///
/// Through abstract types the Value type can be extended in whatever way is
/// suited by the application/user site without every netidx user needing to
/// agree on a new protocol extension. As long as all the applications using an
/// abstract type register it with the same UUID, and the Pack implementation
/// remains compatible, then it can be seamlessly used without interfering with
/// non participarting applications.
#[derive(Clone)]
#[repr(transparent)]
pub struct Abstract(Arc<AbstractInner>);

impl Abstract {
    /// Look up the UUID of the concrete type of this Abstract
    pub fn id(&self) -> Uuid {
        self.0.id
    }

    pub(crate) fn identity(&self) -> usize {
        Arc::as_ptr(&self.0) as *const () as usize
    }

    pub(crate) fn strong_count(&self) -> usize {
        Arc::strong_count(&self.0)
    }

    /// Downcast &self to &T. If self isn't a T then return None.
    pub fn downcast_ref<T: Any + Send + Sync>(&self) -> Option<&T> {
        (&*self.0.t).downcast_ref::<T>()
    }

    /// This value as the trait object `D`, if its type registered it
    /// ([`AbstractWrapper::register_trait`]): the way to use an abstract
    /// value through a trait without knowing its concrete type.
    pub fn as_dyn<D: ?Sized + 'static>(&self) -> Option<&D> {
        let tr = TypeId::of::<D>();
        let caster = {
            let traits = self.0.vtable.traits.read();
            traits.iter().find(|(t, _)| *t == tr)?.1.clone()
        };
        let Caster(cast) = caster.downcast_ref::<Caster<D>>()?;
        cast(&*self.0.t)
    }

    /// Whether the type registered as `id` registered the trait object
    /// type whose `TypeId` is `tr` (`TypeId::of::<dyn Tr>()`): the
    /// question [`Self::as_dyn`] answers, asked of a type with no value
    /// of it in hand. False for an id nothing registered.
    pub fn has_trait(id: Uuid, tr: TypeId) -> bool {
        REGISTRY.read().by_uuid.get(&id).is_some_and(|vt| vt.has_trait(tr))
    }

    /// Register a new abstract type, return an object that will wrap instances
    /// of T as an Abstract.
    ///
    /// Register is idempotent.
    ///
    /// - it is an error to register T with multiple different ids
    /// - it is an error to register the same id with multiple Ts
    pub fn register<T: Any + Debug + Pack + Hash + Eq + Ord + Send + Sync>(
        id: Uuid,
    ) -> anyhow::Result<AbstractWrapper<T>> {
        let vtable = REGISTRY.write().insert::<T>(id)?;
        Ok(AbstractWrapper { id, vtable, t: PhantomData })
    }
}

impl Default for Abstract {
    fn default() -> Self {
        let reg = REGISTRY.read();
        Abstract(Arc::new(AbstractInner {
            id: UNKNOWN_ID,
            vtable: reg.by_uuid[&UNKNOWN_ID].clone(),
            t: Box::new(UnknownAbstractType),
        }))
    }
}

impl fmt::Debug for Abstract {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "Abstract(")?;
        (self.0.vtable.debug)(self, f)?;
        write!(f, ")")
    }
}

impl Pack for Abstract {
    fn encoded_len(&self) -> usize {
        let id_len = Pack::encoded_len(&self.0.id);
        let t_len = (self.0.vtable.encoded_len)(self);
        len_wrapped_len(id_len + t_len)
    }

    fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
        len_wrapped_encode(buf, self, |buf| {
            Pack::encode(&self.0.id, buf)?;
            (self.0.vtable.encode)(self, buf)
        })
    }

    fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
        len_wrapped_decode(buf, |buf| {
            let id: Uuid = Pack::decode(buf)?;
            let reg = REGISTRY.read();
            match reg.by_uuid.get(&id) {
                Some(vtable) => {
                    let t = (vtable.decode)(buf)?;
                    Ok(Abstract(Arc::new(AbstractInner {
                        id,
                        vtable: vtable.clone(),
                        t,
                    })))
                }
                None => Ok(Abstract(Arc::new(AbstractInner {
                    id,
                    vtable: reg.by_uuid[&UNKNOWN_ID].clone(),
                    t: Box::new(UnknownAbstractType::decode(buf)?),
                }))),
            }
        })
    }
}

impl Serialize for Abstract {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let buf = utils::pack(self).map_err(|e| ser::Error::custom(e))?;
        buf.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Abstract {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut buf = Bytes::deserialize(deserializer)?;
        Pack::decode(&mut buf).map_err(|e| de::Error::custom(e))
    }
}

impl Hash for Abstract {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self.0.vtable.hash)(self, state)
    }
}

impl PartialEq for Abstract {
    fn eq(&self, other: &Self) -> bool {
        (self.0.vtable.eq)(self, other)
    }
}

impl Eq for Abstract {}

impl PartialOrd for Abstract {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Abstract {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.0.vtable.ord)(self, other)
    }
}
