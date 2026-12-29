//! Hierarchical path handling and manipulation.
use crate::pack::{Pack, PackError};
use arcstr::{ArcStr, literal};
use bytes::{Buf, BufMut};
use escaping::Escape;
use std::{
    borrow::{Borrow, Cow},
    cell::RefCell,
    cmp::{Eq, Ord, PartialEq, PartialOrd},
    collections::BTreeMap,
    convert::{AsRef, From},
    fmt,
    iter::{DoubleEndedIterator, Iterator},
    ops::{Bound, Deref},
    result::Result,
    str::{self, FromStr},
    sync::LazyLock,
};

pub const SEP: char = '/';
pub const ROOT: &str = "/";
pub static PATH_ESC: LazyLock<Escape> =
    LazyLock::new(|| Escape::new('\\', &['\\', '/'], &[], None).unwrap());

fn is_canonical(s: &str) -> bool {
    for _ in Path::parts(s).filter(|p| *p == "") {
        return false;
    }
    true
}

fn canonize(s: &str) -> String {
    let mut res = String::with_capacity(s.len());
    if s.len() > 0 {
        if s.starts_with(SEP) {
            res.push(SEP)
        }
        let mut first = true;
        for p in Path::parts(s).filter(|p| *p != "") {
            if first {
                first = false;
            } else {
                res.push(SEP)
            }
            res.push_str(p);
        }
    }
    res
}

/// A path in the netidx namespace.
///
/// Paths are immutable and reference counted.
/// Path components are seperated by /, which may be escaped
/// with \. / and \ are the only special characters in path, any other
/// unicode character may be used. Path lengths are not limited on the
/// local machine, but may be restricted by maximum message size on
/// the wire.
#[derive(Debug, Clone, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Path(ArcStr);

impl Pack for Path {
    fn encoded_len(&self) -> usize {
        <ArcStr as Pack>::encoded_len(&self.0)
    }

    fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
        <ArcStr as Pack>::encode(&self.0, buf)
    }

    fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
        Ok(Path::from(<ArcStr as Pack>::decode(buf)?))
    }
}

impl fmt::Display for Path {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for Path {
    fn as_ref(&self) -> &str {
        &*self.0
    }
}

impl Borrow<str> for Path {
    fn borrow(&self) -> &str {
        &*self.0
    }
}

impl Deref for Path {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl From<String> for Path {
    fn from(s: String) -> Path {
        if is_canonical(&s) {
            Path(ArcStr::from(s))
        } else {
            Path(ArcStr::from(canonize(&s)))
        }
    }
}

impl From<&'static str> for Path {
    fn from(s: &'static str) -> Path {
        if is_canonical(s) {
            Path(ArcStr::from(s))
        } else {
            Path(ArcStr::from(canonize(s)))
        }
    }
}

impl<'a> From<&'a String> for Path {
    fn from(s: &String) -> Path {
        if is_canonical(s.as_str()) {
            Path(ArcStr::from(s.clone()))
        } else {
            Path(ArcStr::from(canonize(s.as_str())))
        }
    }
}

impl From<ArcStr> for Path {
    fn from(s: ArcStr) -> Path {
        if is_canonical(&*s) { Path(s) } else { Path(ArcStr::from(canonize(&*s))) }
    }
}

impl From<&ArcStr> for Path {
    fn from(s: &ArcStr) -> Path {
        if is_canonical(s) { Path(s.clone()) } else { Path(ArcStr::from(canonize(s))) }
    }
}

impl<C: Borrow<str>> FromIterator<C> for Path {
    fn from_iter<T: IntoIterator<Item = C>>(iter: T) -> Self {
        thread_local! {
            static BUF: RefCell<String> = RefCell::new(String::new());
        }
        BUF.with_borrow_mut(|buf| {
            buf.clear();
            buf.push(SEP);
            for c in iter {
                PATH_ESC.escape_to(c.borrow(), buf);
                buf.push(SEP)
            }
            if buf.len() > 1 {
                buf.pop(); // remove trailing sep
            }
            Self(ArcStr::from(buf.as_str()))
        })
    }
}

impl FromStr for Path {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if is_canonical(s) {
            Ok(Path(ArcStr::from(s)))
        } else {
            Ok(Path(ArcStr::from(canonize(s))))
        }
    }
}

impl Into<ArcStr> for Path {
    fn into(self) -> ArcStr {
        self.0
    }
}

pub enum DirNames<'a> {
    Root(bool),
    Path { cur: &'a str, all: &'a str, base: usize },
}

impl<'a> Iterator for DirNames<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            DirNames::Path { cur, all, base } => {
                if *base >= all.len() {
                    None
                } else {
                    match Path::find_sep(cur) {
                        None => {
                            *base = all.len();
                            Some(all)
                        }
                        Some(p) => {
                            let end = *base + p;
                            *base = end + 1;
                            *cur = &all[*base..];
                            Some(if end == 0 { ROOT } else { &all[..end] })
                        }
                    }
                }
            }
            DirNames::Root(true) => {
                *self = DirNames::Root(false);
                Some("/")
            }
            DirNames::Root(false) => None,
        }
    }
}

impl<'a> DoubleEndedIterator for DirNames<'a> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            DirNames::Path { cur: _, all, base: _ } => match Path::dirname(*all) {
                Some(dn) => {
                    let res = *all;
                    *all = dn;
                    Some(res)
                }
                None => {
                    let res = *all;
                    if all == &ROOT || !Path::is_absolute(all) {
                        *self = DirNames::Root(false);
                    } else {
                        *all = ROOT;
                    }
                    Some(res)
                }
            },
            DirNames::Root(true) => {
                *self = DirNames::Root(false);
                Some("/")
            }
            DirNames::Root(false) => None,
        }
    }
}

impl Path {
    pub const SEP: char = SEP;
    pub const ROOT: &str = ROOT;

    /// create a path from a non static str by copying the contents of the str
    pub fn from_str(s: &str) -> Self {
        if is_canonical(s) {
            Path(ArcStr::from(s))
        } else {
            Path(ArcStr::from(canonize(s)))
        }
    }

    /// returns /
    pub fn root() -> Path {
        Path(literal!("/"))
    }

    /// returns true if the path starts with /, false otherwise
    pub fn is_absolute<T: AsRef<str> + ?Sized>(p: &T) -> bool {
        p.as_ref().starts_with(SEP)
    }

    /// true if this path is a parent to the specified path. A path is it's own parent.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// assert!(Path::is_parent("/", "/foo/bar/baz"));
    /// assert!(Path::is_parent("/foo/bar", "/foo/bar/baz"));
    /// assert!(!Path::is_parent("/foo/bar", "/foo/bareth/bazeth"));
    /// assert!(Path::is_parent("/foo/bar", "/foo/bar"));
    /// ```
    pub fn is_parent<T: AsRef<str> + ?Sized, U: AsRef<str> + ?Sized>(
        parent: &T,
        other: &U,
    ) -> bool {
        let parent = parent.as_ref();
        let other = other.as_ref();
        parent == "/"
            || (other.starts_with(parent)
                && (other.len() == parent.len()
                    || other.as_bytes()[parent.len()] == SEP as u8))
    }

    /// true if this path is the parent to the specified path, and is
    /// exactly 1 level above the specfied path.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// assert!(!Path::is_immediate_parent("/", "/foo/bar/baz"));
    /// assert!(Path::is_immediate_parent("/foo/bar", "/foo/bar/baz"));
    /// assert!(!Path::is_immediate_parent("/foo/bar", "/foo/bareth/bazeth"));
    /// assert!(!Path::is_immediate_parent("/foo/bar", "/foo/bar"));
    /// assert!(!Path::is_immediate_parent("/", "/"));
    /// ```
    pub fn is_immediate_parent<T: AsRef<str> + ?Sized, U: AsRef<str> + ?Sized>(
        parent: &T,
        other: &U,
    ) -> bool {
        let parent = if parent.as_ref() == "/" { None } else { Some(parent.as_ref()) };
        other.as_ref().len() > 0
            && other.as_ref() != "/"
            && Path::dirname(other) == parent
    }

    /// strips prefix from path at the separator boundry, including
    /// the separator. Returns None if prefix is not a parent of path
    /// (even if it happens to be a prefix).
    pub fn strip_prefix<'a, T: AsRef<str> + ?Sized, U: AsRef<str> + ?Sized>(
        prefix: &T,
        path: &'a U,
    ) -> Option<&'a str> {
        if Path::is_parent(prefix, path) {
            path.as_ref()
                .strip_prefix(prefix.as_ref())
                .map(|s| s.strip_prefix("/").unwrap_or(s))
        } else {
            None
        }
    }

    /// finds the longest common parent of the two specified paths, /
    /// in the case they are completely disjoint.
    pub fn lcp<'a, T: AsRef<str> + ?Sized, U: AsRef<str> + ?Sized>(
        path0: &'a T,
        path1: &'a U,
    ) -> &'a str {
        let (mut p0, p1) = if path0.as_ref().len() <= path1.as_ref().len() {
            (path0.as_ref(), path1.as_ref())
        } else {
            (path1.as_ref(), path0.as_ref())
        };
        loop {
            if Path::is_parent(p0, p1) {
                return p0;
            } else {
                match Path::dirname(p0) {
                    Some(p) => p0 = p,
                    None => return "/",
                }
            }
        }
    }

    /// This will escape the path seperator and the escape character
    /// in a path part. If you want to be sure that e.g. `append` will
    /// only append 1 level, then you should call this function on
    /// your part before appending it.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// assert_eq!("foo\\/bar", &*Path::escape("foo/bar"));
    /// assert_eq!("\\\\hello world", &*Path::escape("\\hello world"));
    /// ```
    pub fn escape<'a, T: AsRef<str> + ?Sized>(s: &'a T) -> Cow<'a, str> {
        PATH_ESC.escape(s)
    }

    /// This will unescape the path seperator and the escape character
    /// in a path part.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// assert_eq!("foo/bar", &*Path::unescape("foo\\/bar"));
    /// assert_eq!("\\hello world", &*Path::unescape("\\\\hello world"));
    /// ```
    pub fn unescape<'a, T: AsRef<str> + ?Sized>(s: &'a T) -> Cow<'a, str> {
        PATH_ESC.unescape(s)
    }

    /// return a new path with the specified string appended as a new
    /// part separated by the pathsep char.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::root().append("bar").append("baz");
    /// assert_eq!(&*p, "/bar/baz");
    ///
    /// let p = Path::root().append("/bar").append("//baz//////foo/");
    /// assert_eq!(&*p, "/bar/baz/foo");
    /// ```
    pub fn append<T: AsRef<str> + ?Sized>(&self, other: &T) -> Self {
        let other = other.as_ref();
        if other.len() == 0 {
            self.clone()
        } else {
            let mut res = String::with_capacity(self.as_ref().len() + other.len());
            res.push_str(self.as_ref());
            res.push(SEP);
            res.push_str(other);
            Path::from(res)
        }
    }

    /// alias for append
    pub fn join<T: AsRef<str> + ?Sized>(&self, other: &T) -> Self {
        self.append(other)
    }

    /// return an iterator over the parts of the path. The path
    /// separator may be escaped with \. and a literal \ may be
    /// represented as \\.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("/foo/bar/baz");
    /// assert_eq!(Path::parts(&p).collect::<Vec<_>>(), vec!["foo", "bar", "baz"]);
    ///
    /// let p = Path::from(r"/foo\/bar/baz");
    /// assert_eq!(Path::parts(&p).collect::<Vec<_>>(), vec![r"foo\/bar", "baz"]);
    ///
    /// let p = Path::from(r"/foo\\/bar/baz");
    /// assert_eq!(Path::parts(&p).collect::<Vec<_>>(), vec![r"foo\\", "bar", "baz"]);
    ///
    /// let p = Path::from(r"/foo\\\/bar/baz");
    /// assert_eq!(Path::parts(&p).collect::<Vec<_>>(), vec![r"foo\\\/bar", "baz"]);
    /// ```
    pub fn parts<T: AsRef<str> + ?Sized>(s: &T) -> impl Iterator<Item = &str> {
        let s = s.as_ref();
        let skip = if s == "/" {
            2
        } else if s.starts_with("/") {
            1
        } else {
            0
        };
        let e = PATH_ESC.clone();
        e.split(s, SEP).skip(skip)
    }

    /// Return an iterator over all the dirnames in the path starting
    /// from the root and ending with the entire path.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("/some/path/ending/in/foo");
    /// let mut bn = Path::dirnames(&p);
    /// assert_eq!(bn.next(), Some("/"));
    /// assert_eq!(bn.next(), Some("/some"));
    /// assert_eq!(bn.next(), Some("/some/path"));
    /// assert_eq!(bn.next(), Some("/some/path/ending"));
    /// assert_eq!(bn.next(), Some("/some/path/ending/in"));
    /// assert_eq!(bn.next(), Some("/some/path/ending/in/foo"));
    /// assert_eq!(bn.next(), None);
    /// let mut bn = Path::dirnames(&p);
    /// assert_eq!(bn.next_back(), Some("/some/path/ending/in/foo"));
    /// assert_eq!(bn.next_back(), Some("/some/path/ending/in"));
    /// assert_eq!(bn.next_back(), Some("/some/path/ending"));
    /// assert_eq!(bn.next_back(), Some("/some/path"));
    /// assert_eq!(bn.next_back(), Some("/some"));
    /// assert_eq!(bn.next_back(), Some("/"));
    /// assert_eq!(bn.next_back(), None);
    /// ```
    pub fn dirnames<'a, T: AsRef<str> + ?Sized>(s: &'a T) -> DirNames<'a> {
        let s = s.as_ref();
        if s.is_empty() {
            DirNames::Root(false)
        } else if s == "/" {
            DirNames::Root(true)
        } else {
            DirNames::Path { cur: s, all: s, base: 0 }
        }
    }

    /// Iterate all entries in `map` whose key is `path` or an ancestor of `path`,
    /// ordered from the deepest (longest) ancestor up to `"/"`.
    ///
    /// # Examples
    /// ```
    /// use std::collections::BTreeMap;
    /// use netidx_core::path::Path;
    /// let mut m = BTreeMap::new();
    /// m.insert(Path::from("/"), 0);
    /// m.insert(Path::from("/db"), 1);
    /// m.insert(Path::from("/db-old"), 2);
    /// let found: Vec<_> = Path::ancestors(&m, "/db/item")
    ///     .map(|(k, v)| (&**k, *v))
    ///     .collect();
    /// assert_eq!(found, vec![("/db", 1), ("/", 0)]);
    /// ```
    pub fn ancestors<'a, 'b, V, T: AsRef<str> + ?Sized>(
        map: &'a BTreeMap<Path, V>,
        path: &'b T,
    ) -> impl Iterator<Item = (&'a Path, &'a V)> {
        let dirs =
            if map.is_empty() { DirNames::Root(false) } else { Path::dirnames(path) };
        dirs.rev().filter_map(|p| map.get_key_value(p))
    }

    /// Find the deepest (longest) entry in `map` whose key is `path` or an
    /// ancestor of `path`.
    ///
    /// # Examples
    /// ```
    /// use std::collections::BTreeMap;
    /// use netidx_core::path::Path;
    /// let mut m = BTreeMap::new();
    /// m.insert(Path::from("/db"), 1);
    /// m.insert(Path::from("/db-old"), 2);
    /// m.insert(Path::from("/foo"), 3);
    /// assert_eq!(
    ///     Path::find_ancestor(&m, "/db/item").map(|(k, v)| (&**k, *v)),
    ///     Some(("/db", 1)),
    /// );
    /// assert_eq!(Path::find_ancestor(&m, "/foobar"), None);
    /// ```
    pub fn find_ancestor<'a, V, T: AsRef<str> + ?Sized>(
        map: &'a BTreeMap<Path, V>,
        path: &T,
    ) -> Option<(&'a Path, &'a V)> {
        Path::ancestors(map, path).next()
    }

    /// Find the deepest (longest) entry in `map` whose key is `path` or an
    /// ancestor of `path`, returning a mutable reference to its value.
    ///
    /// # Examples
    /// ```
    /// use std::collections::BTreeMap;
    /// use netidx_core::path::Path;
    /// let mut m = BTreeMap::new();
    /// m.insert(Path::from("/db"), 1);
    /// m.insert(Path::from("/db-old"), 2);
    /// if let Some((_, v)) = Path::find_ancestor_mut(&mut m, "/db/item") {
    ///     *v = 10;
    /// }
    /// assert_eq!(m.get("/db"), Some(&10));
    /// assert_eq!(m.get("/db-old"), Some(&2));
    /// ```
    pub fn find_ancestor_mut<'a, V, T: AsRef<str> + ?Sized>(
        map: &'a mut BTreeMap<Path, V>,
        path: &T,
    ) -> Option<(&'a Path, &'a mut V)> {
        if map.is_empty() {
            return None;
        }
        let key = Path::dirnames(path).rev().find(|&p| map.contains_key(p))?;
        map.range_mut::<str, _>((Bound::Included(key), Bound::Included(key))).next()
    }

    /// Return the number of levels in the path.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("/foo/bar/baz");
    /// assert_eq!(Path::levels(&p), 3);
    /// ```
    pub fn levels<T: AsRef<str> + ?Sized>(s: &T) -> usize {
        let mut p = 0;
        for _ in Path::parts(s) {
            p += 1
        }
        p
    }

    /// return the path without the last part, or return None if the
    /// path is empty or /.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("/foo/bar/baz");
    /// assert_eq!(Path::dirname(&p), Some("/foo/bar"));
    ///
    /// let p = Path::root();
    /// assert_eq!(Path::dirname(&p), None);
    ///
    /// let p = Path::from("/foo");
    /// assert_eq!(Path::dirname(&p), None);
    /// ```
    pub fn dirname<'a, T: AsRef<str> + ?Sized>(s: &'a T) -> Option<&'a str> {
        let s = s.as_ref();
        Path::rfind_sep(s).and_then(|i| if i == 0 { None } else { Some(&s[0..i]) })
    }

    pub fn dirname_with_sep<T: AsRef<str> + ?Sized>(s: &T) -> Option<&str> {
        let s = s.as_ref();
        Path::rfind_sep(s).and_then(|i| if i == 0 { None } else { Some(&s[0..i + 1]) })
    }

    /// return the last part of the path, or return None if the path
    /// is empty.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("/foo/bar/baz");
    /// assert_eq!(Path::basename(&p), Some("baz"));
    ///
    /// let p = Path::from("foo");
    /// assert_eq!(Path::basename(&p), Some("foo"));
    ///
    /// let p = Path::from("foo/bar");
    /// assert_eq!(Path::basename(&p), Some("bar"));
    ///
    /// let p = Path::from("");
    /// assert_eq!(Path::basename(&p), None);
    ///
    /// let p = Path::from("/");
    /// assert_eq!(Path::basename(&p), None);
    /// ```
    pub fn basename<T: AsRef<str> + ?Sized>(s: &T) -> Option<&str> {
        let s = s.as_ref();
        match Path::rfind_sep(s) {
            None => {
                if s.len() > 0 {
                    Some(s)
                } else {
                    None
                }
            }
            Some(i) => {
                if s.len() <= 1 {
                    None
                } else {
                    Some(&s[i + 1..s.len()])
                }
            }
        }
    }

    /// return the position of the last path separator in the path, or
    /// None if there isn't one.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("/foo/bar/baz");
    /// assert_eq!(Path::rfind_sep(&p), Some(8));
    ///
    /// let p = Path::from("");
    /// assert_eq!(Path::rfind_sep(&p), None);
    /// ```
    pub fn rfind_sep<T: AsRef<str> + ?Sized>(s: &T) -> Option<usize> {
        let s = s.as_ref();
        s.rmatch_indices(SEP).map(|(i, _)| i).find(|&i| !PATH_ESC.is_escaped(s, i))
    }

    /// return the position of the first path separator in the path, or
    /// None if there isn't one.
    ///
    /// # Examples
    /// ```
    /// use netidx_core::path::Path;
    /// let p = Path::from("foo/bar/baz");
    /// assert_eq!(Path::find_sep(&p), Some(3));
    ///
    /// let p = Path::from("");
    /// assert_eq!(Path::find_sep(&p), None);
    ///
    /// assert_eq!(Path::find_sep(r"foo\/bar/baz"), Some(8));
    /// ```
    pub fn find_sep<T: AsRef<str> + ?Sized>(s: &T) -> Option<usize> {
        let s = s.as_ref();
        s.match_indices(SEP).map(|(i, _)| i).find(|&i| !PATH_ESC.is_escaped(s, i))
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn a_path_keeps_the_names_it_is_made_of() {
        let chars = ["a", "é", "/", "\\"];
        let two = chars.iter().flat_map(|a| chars.iter().map(move |b| format!("{a}{b}")));
        let names = chars.iter().map(|c| c.to_string()).chain(two).collect::<Vec<_>>();
        for (a, b) in names.iter().flat_map(|a| names.iter().map(move |b| (a, b))) {
            let names = [a.as_str(), b, a];
            let path = names.into_iter().collect::<Path>();
            assert_eq!(Path::from(ArcStr::from(&*path)), path);
            assert_eq!(Path::levels(&path), 3, "{path}");
            assert!(Path::parts(&path).map(Path::unescape).eq(names), "{path}");
        }
    }

    #[test]
    fn dirnames_are_the_parents_of_a_path() {
        let chars = ["a", "é", r"\/", r"\\"];
        let two = chars.iter().flat_map(|a| chars.iter().map(move |b| format!("{a}{b}")));
        let names = chars.iter().map(|c| c.to_string()).chain(two).collect::<Vec<_>>();
        let mut paths = vec![vec![String::from("/")]];
        for depth in 0..3 {
            let below = |dirs: &Vec<String>| {
                let parent = if depth == 0 { "" } else { dirs[depth].as_str() };
                let path = |n| format!("{parent}/{n}");
                let with = |n| dirs.iter().cloned().chain([path(n)]).collect::<Vec<_>>();
                names.iter().map(with).collect::<Vec<_>>()
            };
            paths = paths.iter().flat_map(below).collect();
            for dirs in &paths {
                let path = &dirs[depth + 1];
                assert!(Path::dirnames(path).eq(dirs.iter()), "{path}");
                assert!(Path::dirnames(path).rev().eq(dirs.iter().rev()), "{path}");
            }
        }
    }

    #[test]
    fn dirnames_edge_cases() {
        assert_eq!(Path::dirnames("").collect::<Vec<_>>(), Vec::<&str>::new());
        assert_eq!(Path::dirnames("").rev().collect::<Vec<_>>(), Vec::<&str>::new());
        assert_eq!(Path::dirnames("/").collect::<Vec<_>>(), vec!["/"]);
        assert_eq!(Path::dirnames("/").rev().collect::<Vec<_>>(), vec!["/"]);
        assert_eq!(Path::dirnames("a/b").collect::<Vec<_>>(), vec!["a", "a/b"]);
        assert_eq!(Path::dirnames("a/b").rev().collect::<Vec<_>>(), vec!["a/b", "a"]);
    }

    #[test]
    fn find_ancestor_handles_siblings_prefixes_nesting_and_escapes() {
        let empty: BTreeMap<Path, i32> = BTreeMap::new();
        assert_eq!(Path::find_ancestor(&empty, "/db/x"), None);
        assert_eq!(Path::ancestors(&empty, "/db/x").count(), 0);

        let mut map = BTreeMap::new();
        for (p, v) in [
            ("/db", 1),
            ("/db-old", 2),
            ("/db.bak", 3),
            ("/db space", 4),
            ("/db/sub", 5),
            ("/foo", 6),
            (r"/esc\/child", 7),
            ("/esc", 8),
        ] {
            map.insert(Path::from(p), v);
        }

        fn got<'a>(map: &'a BTreeMap<Path, i32>, p: &str) -> Option<(&'a str, i32)> {
            Path::find_ancestor(map, p).map(|(k, v)| (&**k, *v))
        }

        // Siblings sorting between `/db` and `/db/...` (` `, `-`, `.` < `/`)
        assert_eq!(got(&map, "/db"), Some(("/db", 1)));
        assert_eq!(got(&map, "/db/x"), Some(("/db", 1)));
        assert_eq!(got(&map, "/db/a/b"), Some(("/db", 1)));
        assert_eq!(got(&map, "/db-old"), Some(("/db-old", 2)));
        assert_eq!(got(&map, "/db-old/x"), Some(("/db-old", 2)));
        assert_eq!(got(&map, "/db.bak/x"), Some(("/db.bak", 3)));
        assert_eq!(got(&map, "/db space/x"), Some(("/db space", 4)));
        assert_eq!(got(&map, "/db-other/x"), None);

        // Nested entry sorting before a sibling under `/db`
        assert_eq!(got(&map, "/db/sub"), Some(("/db/sub", 5)));
        assert_eq!(got(&map, "/db/sub/x"), Some(("/db/sub", 5)));
        assert_eq!(got(&map, "/db/t"), Some(("/db", 1)));

        // Byte-prefix non-ancestor (`/foo` vs `/foobar`)
        assert_eq!(got(&map, "/foo"), Some(("/foo", 6)));
        assert_eq!(got(&map, "/foo/bar"), Some(("/foo", 6)));
        assert_eq!(got(&map, "/foobar"), None);
        assert_eq!(got(&map, "/foobar/baz"), None);

        // Escaped separator inside a path component
        assert_eq!(got(&map, r"/esc\/child/leaf"), Some((r"/esc\/child", 7)));
        assert_eq!(got(&map, "/esc/child/leaf"), Some(("/esc", 8)));
        assert_eq!(got(&map, r"/esc\/other/leaf"), None);

        // Empty and relative paths do not match root
        map.insert(Path::root(), 0);
        assert_eq!(got(&map, ""), None);
        assert_eq!(got(&map, "relative/path"), None);
        assert_eq!(got(&map, "/"), Some(("/", 0)));
        assert_eq!(got(&map, "/unmatched/x"), Some(("/", 0)));
        assert_eq!(got(&map, "/foobar"), Some(("/", 0)));

        // Full ancestor chain from deepest to shallowest
        let chain: Vec<_> =
            Path::ancestors(&map, "/db/sub/leaf").map(|(k, v)| (&**k, *v)).collect();
        assert_eq!(chain, vec![("/db/sub", 5), ("/db", 1), ("/", 0)]);

        // Strict ancestor lookup excludes the path itself (including root fallback)
        let strict = |p: &str| {
            Path::ancestors(&map, p)
                .find(|(k, _)| k.as_ref() != p)
                .map(|(k, v)| (&**k, *v))
        };
        assert_eq!(strict("/db/sub"), Some(("/db", 1)));
        assert_eq!(strict("/db/t"), Some(("/db", 1)));
        assert_eq!(strict("/db"), Some(("/", 0)));
        assert_eq!(strict("/"), None);

        // Returned reference is not tied to the lifetime of the lookup path
        let found = {
            let tmp = Path::from(String::from("/db/x"));
            Path::find_ancestor(&map, &tmp)
        };
        assert_eq!(found.map(|(k, v)| (&**k, *v)), Some(("/db", 1)));
    }

    #[test]
    fn find_ancestor_mut_updates_deepest_matching_entry() {
        let mut empty: BTreeMap<Path, i32> = BTreeMap::new();
        assert_eq!(Path::find_ancestor_mut(&mut empty, "/db/x"), None);

        let mut map = BTreeMap::new();
        map.insert(Path::from("/db"), 1);
        map.insert(Path::from("/db-old"), 2);
        map.insert(Path::from("/foo"), 3);

        let entry = {
            let tmp = Path::from(String::from("/db/item"));
            Path::find_ancestor_mut(&mut map, &tmp)
        };
        let (k, v) = entry.unwrap();
        assert_eq!(&**k, "/db");
        *v = 10;

        assert_eq!(map.get("/db"), Some(&10));
        assert_eq!(map.get("/db-old"), Some(&2));
        assert_eq!(Path::find_ancestor_mut(&mut map, "/foobar"), None);
        assert_eq!(map.get("/foo"), Some(&3));
    }
}
