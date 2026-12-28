use anyhow::{Result, anyhow};
use arcstr::ArcStr;

#[cfg(unix)]
pub(crate) mod unix;

#[cfg(windows)]
pub(crate) mod windows;

// CR gemini for claude: [bug/medium] parse_id_output and end_of_name still break on
// field boundaries and several real id/AD outputs. (1) parse_id_output scans to EOF
// without stopping at the next field: when a primary gid has no /etc/group name
// (`uid=1000(alice) gid=9999 groups=9999,100(staff)`), `parse_id_output(out, "gid=")`
// bleeds into `groups=` and returns `"staff"` as primary group; on `uid=9999
// gid=100(staff)`, unix `Mapper::user` returns `"staff"` as the username; any trailing
// field after `groups=` containing `(...)` is added as a group; and `uid=`/`gid=`
// allocate an ArcStr for every group in `groups=` only to discard them. (2)
// `out.find(key)` matches inside earlier names, so a username or primary group
// containing `groups=0(wheel),1(a)` or `groups=0(wheel) x=1` injects `"wheel"` into
// `groups`. (3) end_of_name splits on any `,` (without checking `<digits>` follows)
// and any `=` before `)` (without stopping at whitespace in labeled()), so valid AD
// group names like `Sales (EMEA), US` or `Team (A) v=2` are truncated to `Sales (EMEA`
// and `Team (A`, silently bypassing group denies on them. Fix: parse fields
// left-to-right with `key` at start-of-string or after whitespace, stop at the end of
// `key`'s field, require `,` in end_of_name to be followed by ASCII digits and
// `(`/`,`/whitespace/EOF, and require labeled() to match an identifier with no
// whitespace before `=`. (rv-chan-25)
/// The position of the `)` that ends the name `s` starts with. A name may contain
/// parentheses, as Active Directory allows, so it is the one that another entry, another
/// `label=`, or the end of the output follows.
fn end_of_name(s: &str) -> Option<usize> {
    s.match_indices(')').map(|(i, _)| i).find(|i| {
        let rest = &s[i + 1..];
        let field = rest.trim_start();
        let labeled = || {
            field
                .find(['=', '(', ')', ','])
                .is_some_and(|i| i > 0 && field[i..].starts_with('='))
        };
        field.is_empty()
            || rest.starts_with(',')
            || (field.len() < rest.len() && labeled())
    })
}

/// The names in parentheses from `key` on, in the output of `id` or of an id map that
/// answers like it: `uid=1000(eric) gid=100(users) groups=100(users),101(sales (emea))`.
fn parse_id_output(out: &str, key: &str) -> Result<Vec<ArcStr>> {
    let mut names = Vec::new();
    let mut s = match out.find(key) {
        None => return Ok(names),
        Some(i) => &out[i..],
    };
    while let Some(i) = s.find('(') {
        let name = &s[i + 1..];
        let end = end_of_name(name)
            .ok_or_else(|| anyhow!("invalid id command output, expected ')'"))?;
        names.push(ArcStr::from(&name[..end]));
        s = &name[end + 1..];
    }
    Ok(names)
}

pub(crate) mod local_auth {
    use super::*;
    use bytes::{Buf, BufMut, Bytes};
    use netidx_core::pack::{Pack, PackError};
    use netidx_netproto::resolver::HashMethod;

    pub(crate) struct Credential {
        pub(crate) hash_method: HashMethod,
        pub(crate) salt: u128,
        pub(crate) user: ArcStr,
        pub(crate) token: Bytes,
    }

    impl Pack for Credential {
        fn encoded_len(&self) -> usize {
            Pack::encoded_len(&self.hash_method)
                + Pack::encoded_len(&self.salt)
                + Pack::encoded_len(&self.user)
                + Pack::encoded_len(&self.token)
        }

        fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
            Pack::encode(&self.hash_method, buf)?;
            Pack::encode(&self.salt, buf)?;
            Pack::encode(&self.user, buf)?;
            Pack::encode(&self.token, buf)
        }

        fn decode(buf: &mut impl Buf) -> Result<Self, PackError> {
            let hash_method = Pack::decode(buf)?;
            let salt = Pack::decode(buf)?;
            let user = Pack::decode(buf)?;
            let token = Pack::decode(buf)?;
            Ok(Credential { hash_method, salt, user, token })
        }
    }

    #[cfg(windows)]
    pub(crate) use crate::os::windows::local_auth::*;

    #[cfg(unix)]
    pub(crate) use crate::os::unix::local_auth::*;
}

#[cfg(unix)]
pub(crate) use crate::os::unix::Mapper;

#[cfg(windows)]
pub(crate) use crate::os::windows::Mapper;

#[cfg(test)]
mod test {
    use super::parse_id_output;

    #[test]
    fn names_in_id_output() {
        let check = |out: &str, primary: &str, groups: &[&str]| {
            assert_eq!(parse_id_output(out, "gid=").unwrap()[0], primary, "{out}");
            assert_eq!(parse_id_output(out, "groups=").unwrap(), groups, "{out}");
        };
        check("uid=1(e) gid=2(all) groups=2(all),3(b)\n", "all", &["all", "b"]);
        check("uid=1(e) gid=2(all) groups=2(all),77,3(b)", "all", &["all", "b"]);
        check("uid=1(e) gid=2(a b) groups=3(c) context=x_u:y_r", "a b", &["c"]);
        check(
            "uid=1(e (x)) gid=2(a (b) c) groups=2(a (b) c),3(sales (emea)),4((d))\n",
            "a (b) c",
            &["a (b) c", "sales (emea)", "(d)"],
        );
        check("uid=1(e) gid=2(a)b) groups=2(a)b),3(c(),4(d)", "a)b", &["a)b", "c(", "d"]);
        assert!(parse_id_output("gid=2(all", "gid=").is_err());
        assert!(parse_id_output("gid=2()all", "gid=").is_err());
        assert!(parse_id_output("", "gid=").unwrap().is_empty());
    }
}
