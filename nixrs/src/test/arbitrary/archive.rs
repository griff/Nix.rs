use std::collections::BTreeMap;
use std::io::Cursor;

use ::proptest::prelude::*;
use bytes::Bytes;
use proptest::sample::SizeRange;

use crate::archive::NarEvent;
use crate::test::arbitrary::{arb_filename, arb_path};
use crate::test::archive::write_nar;

#[derive(Clone, Debug)]
enum NarTree {
    File(bool, Vec<u8>),
    Symlink(String),
    Dir(BTreeMap<String, NarTree>),
}

impl NarTree {
    fn events(self, name: String, ls: &mut Vec<NarEvent<Cursor<Bytes>>>) {
        match self {
            NarTree::File(executable, contents) => {
                let size = contents.len() as u64;
                let e = NarEvent::File {
                    name: Bytes::from(name),
                    executable,
                    size,
                    reader: Cursor::new(Bytes::from(contents)),
                };
                ls.push(e);
            }
            NarTree::Symlink(target) => {
                let e = NarEvent::Symlink {
                    name: Bytes::from(name),
                    target: Bytes::from(target),
                };
                ls.push(e);
            }
            NarTree::Dir(tree) => {
                let e = NarEvent::StartDirectory {
                    name: Bytes::from(name),
                };
                ls.push(e);
                for (name, node) in tree {
                    node.events(name, ls);
                }
                let e = NarEvent::EndDirectory;
                ls.push(e);
            }
        }
    }

    fn into_events(self) -> Vec<NarEvent<Cursor<Bytes>>> {
        let mut ret = Vec::new();
        self.events(String::new(), &mut ret);
        ret
    }
}

pub struct NarTreeParams {
    pub depth: u32,
    pub desired_size: u32,
    pub expected_branch_size: u32,
    pub file_range: SizeRange,
}

impl Default for NarTreeParams {
    fn default() -> Self {
        Self {
            depth: 20,
            desired_size: 20,
            expected_branch_size: 5,
            file_range: Default::default(),
        }
    }
}

fn arb_nar_tree(args: NarTreeParams) -> impl Strategy<Value = NarTree> {
    let leaf = prop_oneof![
        (any::<bool>(), any_with::<Vec<u8>>((args.file_range, ())))
            .prop_map(|(e, c)| NarTree::File(e, c)),
        arb_path().prop_map(|p| NarTree::Symlink(p.to_str().unwrap().to_owned())),
    ];
    leaf.prop_recursive(
        args.depth,
        args.desired_size,
        args.expected_branch_size,
        move |inner| {
            prop::collection::btree_map(
                arb_filename(),
                inner,
                0..args.expected_branch_size as usize,
            )
            .prop_map(NarTree::Dir)
        },
    )
}

pub fn arb_nar_events(args: NarTreeParams) -> impl Strategy<Value = Vec<NarEvent<Cursor<Bytes>>>> {
    arb_nar_tree(args).prop_map(|tree| tree.into_events())
}

pub fn arb_nar_contents(args: NarTreeParams) -> impl Strategy<Value = Bytes> {
    arb_nar_events(args).prop_map(|events| write_nar(events.iter()))
}
