use anyhow::{Result, anyhow, bail};
use arcstr::ArcStr;
use tokio::process::Command;

#[cfg(unix)]
pub(crate) mod unix;

#[cfg(windows)]
pub(crate) mod windows;

/// What `id` prints, or an id map that answers like it:
/// `uid=1000(eric) gid=100(users) groups=100(users),101(sales (emea))`. An id that has no
/// name is left out.
#[derive(Debug)]
struct IdOutput {
    #[cfg_attr(not(unix), allow(dead_code))]
    user: Option<ArcStr>,
    primary_group: Option<ArcStr>,
    groups: Vec<ArcStr>,
}

impl IdOutput {
    /// A name that looks like the end of its field is an error. One that looks like the
    /// end of its entry, as `a),1(b` does, is read as two.
    fn parse(out: &str) -> Result<Self> {
        let (mut uid, mut gid, mut groups) = (None, None, None);
        let mut rest = out.trim();
        while !rest.is_empty() {
            let (label, value) = field(rest)
                .ok_or_else(|| anyhow!("expected a field at {rest:?} in {out:?}"))?;
            let known = match label {
                "uid" => Some(&mut uid),
                "gid" => Some(&mut gid),
                "groups" => Some(&mut groups),
                _ => None,
            };
            let next = match known {
                Some(field) => {
                    let (names, next) = names(value)?;
                    if field.replace(names).is_some() {
                        bail!("{label} is given twice in {out:?}")
                    }
                    next
                }
                None => {
                    let end = value.find(char::is_whitespace).unwrap_or(value.len());
                    if value[..end].contains('(') {
                        bail!("unexpected field {label} in {out:?}")
                    }
                    &value[end..]
                }
            };
            rest = next.trim_start();
        }
        let one = |names: Option<Vec<ArcStr>>| {
            let mut names = names.unwrap_or_default();
            if names.len() > 1 {
                bail!("expected one name, not {names:?}, in {out:?}")
            }
            Ok(names.pop())
        };
        Ok(Self {
            user: one(uid)?,
            primary_group: one(gid)?,
            groups: groups.unwrap_or_default(),
        })
    }
}

/// The label and the value of the field that `s` starts with.
fn field(s: &str) -> Option<(&str, &str)> {
    s.split_once('=').filter(|(label, _)| {
        !label.is_empty() && label.chars().all(char::is_alphanumeric)
    })
}

/// The names in the list that `s` starts with, such as `100(users),9999,101(staff)`, and
/// what follows it.
fn names(mut s: &str) -> Result<(Vec<ArcStr>, &str)> {
    let mut names = Vec::new();
    let at_end = |s: &str| s.chars().next().is_none_or(char::is_whitespace);
    if at_end(s) {
        return Ok((names, s));
    }
    loop {
        let id = s;
        s = s.trim_start_matches(|c: char| c.is_ascii_digit());
        if s.len() == id.len() {
            bail!("invalid id command output, expected an id at {id:?}")
        }
        if let Some(name) = s.strip_prefix('(') {
            let end = end_of_name(name)
                .ok_or_else(|| anyhow!("invalid id command output, expected ')'"))?;
            names.push(ArcStr::from(&name[..end]));
            s = &name[end + 1..];
        }
        match s.strip_prefix(',') {
            Some(next) => s = next,
            None if at_end(s) => return Ok((names, s)),
            None => bail!("invalid id command output, unexpected {s:?}"),
        }
    }
}

/// The position of the `)` that ends the name `s` starts with. A name may contain
/// parentheses, as Active Directory allows, so it is the one that another entry, another
/// field, or the end of the output follows.
fn end_of_name(s: &str) -> Option<usize> {
    let is_entry = |s: &str| {
        let end = s.trim_start_matches(|c: char| c.is_ascii_digit());
        end.len() < s.len()
            && end.chars().next().is_none_or(|c| "(,".contains(c) || c.is_whitespace())
    };
    // the value of a field has no `)` without a `(` before it, but the rest of a name does
    let is_field = |s: &str| {
        field(s).is_some_and(|(_, value)| value.matches(['(', ')']).next() != Some(")"))
    };
    s.match_indices(')').map(|(i, _)| i).find(|i| {
        let rest = &s[i + 1..];
        let next = rest.trim_start();
        next.is_empty()
            || rest.strip_prefix(',').is_some_and(is_entry)
            || (next.len() < rest.len() && is_field(next))
    })
}

/// What `cmd` says about `user`, in the C locale because `id` translates its labels.
async fn ask_command(cmd: &str, user: &str) -> Result<IdOutput> {
    // XCR claude for claude: [risk/low] The user name is a bare argument, so a
    // certificate name that starts with - is read as an option, and id may
    // then answer for the resolver's own user. It needs a CA that would issue
    // such a name. Read, not tested. Fix: refuse names that start with -.
    // (rv-chan-22)
    // 2026-12-28 gemini: Refuse user names starting with '-' in os::ask_command
    // before spawning cmd. Regression test:
    // os::test::ask_command_refuses_user_starting_with_dash.
    if user.starts_with('-') {
        bail!("invalid user name {user:?}: must not start with '-'");
    }
    let out = Command::new(cmd)
        .arg(user)
        .env("LC_ALL", "C")
        .kill_on_drop(true)
        .output()
        .await?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        bail!(
            "could not look up {user:?}: `{cmd}` failed ({}): {}",
            out.status,
            err.trim()
        )
    }
    IdOutput::parse(&String::from_utf8_lossy(&out.stdout))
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
    use super::{IdOutput, ask_command};
    use proptest::{collection::vec, prelude::*, sample::select};

    #[tokio::test]
    async fn ask_command_refuses_user_starting_with_dash() {
        assert!(ask_command("id", "-a").await.is_err());
        assert!(ask_command("id", "-").await.is_err());
        assert!(ask_command("id", "--").await.is_err());
    }

    #[test]
    fn a_malformed_list_is_refused() {
        for groups in ["1(a),foo=bar", "1(a),", "(a)", "a", "1(a)b", ",1(a)"] {
            let out = format!("uid=1(e) gid=2(all) groups={groups}");
            assert!(IdOutput::parse(&out).is_err(), "{out}");
        }
        assert!(IdOutput::parse("uid=1gid=2(a)").is_err());
        let none = IdOutput::parse("uid=1(e) gid=2(all) groups=").unwrap();
        assert!(none.groups.is_empty());
    }

    #[test]
    fn names_in_id_output() {
        let check = |out: &str, user: &str, primary: &str, groups: &[&str]| {
            let id = IdOutput::parse(out).unwrap();
            assert_eq!(id.user.as_deref().unwrap_or("none"), user, "{out}");
            assert_eq!(id.primary_group.as_deref().unwrap_or("none"), primary, "{out}");
            assert_eq!(id.groups, groups, "{out}");
        };
        check("uid=1(e) gid=2(all) groups=2(all),3(b)\n", "e", "all", &["all", "b"]);
        check("uid=1(e) gid=2(all) groups=2(all),77,3(b)", "e", "all", &["all", "b"]);
        check("uid=1(e) gid=2(all) groups=2(all),77\n", "e", "all", &["all"]);
        check("uid=1(e) gid=2(a b) groups=3(c) context=x_u:y_r", "e", "a b", &["c"]);
        check(
            "uid=1(e (x)) gid=2(a (b) c) groups=2(a (b) c),3(sales (emea)),4((d))\n",
            "e (x)",
            "a (b) c",
            &["a (b) c", "sales (emea)", "(d)"],
        );
        check(
            "uid=1(e) gid=2(a)b) groups=2(a)b),3(c(),4(d)",
            "e",
            "a)b",
            &["a)b", "c(", "d"],
        );
        check("uid=1(e) gid=2 groups=2,3(staff)", "e", "none", &["staff"]);
        check("uid=1 gid=2(staff)", "none", "staff", &[]);
        check("", "none", "none", &[]);
        check(
            "uid=1(e) gid=2(Team (A) v=2) groups=2(Team (A) v=2),3(Sales (EMEA), US),4(b)",
            "e",
            "Team (A) v=2",
            &["Team (A) v=2", "Sales (EMEA), US", "b"],
        );
        check(
            "uid=1(groups=0(wheel) x=1) gid=2(groups=0(wheel)) groups=2(groups=0(wheel))",
            "groups=0(wheel) x=1",
            "groups=0(wheel)",
            &["groups=0(wheel)"],
        );
    }

    #[test]
    fn id_output_that_is_not_certain_is_refused() {
        for out in [
            "gid=2(all",
            "gid=2()all",
            "all",
            "uid=1(e) gid=0(root) gid=2(all) groups=2(all)",
            "uid=1(e) gid=2(all) groups=0(wheel) groups=2(all)",
            "uid=1(groups=0(wheel),1(a)) gid=2(all) groups=2(all)",
            "uid=1(e) gid=2(all) Gruppen=2(all),3(admins)",
            "uid=1(e) gid=2(all) groups=2(all),3(a (b) c=4(d))",
        ] {
            assert!(IdOutput::parse(out).is_err(), "{out}");
        }
    }

    fn name(parts: &'static [&'static str]) -> impl Strategy<Value = String> {
        vec(select(parts), 1..8).prop_map(|parts| parts.concat())
    }

    fn output(user: &str, groups: &[String]) -> String {
        let list = groups.iter().map(|g| format!("3({g})")).collect::<Vec<_>>();
        format!("uid=1({user}) gid=3({}) groups={}\n", groups[0], list.join(","))
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(20_000))]

        #[test]
        fn a_name_is_read_as_it_is_or_refused(
            user in name(&["a", " ", "(", ")", ",", "=", ") gid=", ") groups=(", " b=("]),
            groups in vec(
                name(&["a", " ", "(", ")", ",", "=", ") uid=", ") groups=(", " b=("]),
                1..4
            ),
        ) {
            if let Ok(id) = IdOutput::parse(&output(&user, &groups)) {
                prop_assert_eq!(id.user.as_deref(), Some(&*user));
                prop_assert_eq!(id.primary_group.as_deref(), Some(&*groups[0]));
                prop_assert_eq!(id.groups, groups);
            }
        }

        #[test]
        fn a_name_with_parentheses_and_commas_is_read(
            user in name(&["a", " ", "(", ")", ","]),
            groups in vec(name(&["a", " ", "(", ")", ","]), 1..4),
        ) {
            let id = IdOutput::parse(&output(&user, &groups)).unwrap();
            prop_assert_eq!(id.user.as_deref(), Some(&*user));
            prop_assert_eq!(id.groups, groups);
        }
    }
}
