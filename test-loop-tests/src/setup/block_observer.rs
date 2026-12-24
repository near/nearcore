use crate::setup::state::NodeExecutionData;
use crate::utils::node::TestLoopNode;
use near_async::test_loop::data::TestLoopData;
use near_async::test_loop::identifier::Identifier;
use near_primitives::types::BlockHeight;
use std::ops::ControlFlow;

/// Node whose head height decides when a `BlockObserver` is called.
pub enum BlockSource {
    /// The first live node with the lowest head height: nodes the test loop has denylisted, like
    /// killed ones, are skipped.
    SlowestNode,
    /// The node with this identifier. The observer stays with that node: a restarted node gets a
    /// new identifier.
    Node(Identifier),
}

/// The new block a `BlockObserver` is called for.
pub struct ObservedBlock<'a> {
    /// The node selected by the observer's `BlockSource`.
    pub observed_node: &'a TestLoopNode<'a>,
    /// All nodes, in `TestLoopEnv::node_datas` order.
    pub nodes: &'a [TestLoopNode<'a>],
}

impl<'a> ObservedBlock<'a> {
    /// Head height of the observed node.
    pub fn height(&self) -> BlockHeight {
        self.observed_node.head().height
    }

    /// The node with `identifier`.
    pub fn node(&self, identifier: &Identifier) -> &'a TestLoopNode<'a> {
        &self
            .nodes
            .iter()
            .find(|node| node.node_data.identifier == *identifier)
            .unwrap_or_else(|| panic!("no node with identifier {identifier}"))
    }
}

/// Code that runs once per new head height of its `BlockSource`, after a test loop event.
/// Returning `Break` removes the observer.
pub type BlockObserver = Box<dyn FnMut(&ObservedBlock<'_>) -> ControlFlow<()>>;

struct BlockObserverEntry {
    source: BlockSource,
    last_height: Option<BlockHeight>,
    observer: BlockObserver,
}

/// Observers of a `TestLoopEnv`, called in registration order after each test loop event.
#[derive(Default)]
pub(crate) struct BlockObservers {
    entries: Vec<BlockObserverEntry>,
}

impl BlockObservers {
    pub(crate) fn add(&mut self, source: BlockSource, observer: BlockObserver) {
        self.entries.push(BlockObserverEntry { source, last_height: None, observer });
    }

    /// Calls each observer whose source node's head height differs from the height at its
    /// previous call. Removes observers that return `Break`.
    pub(crate) fn call_on_new_blocks(
        &mut self,
        data: &TestLoopData,
        node_datas: &[NodeExecutionData],
    ) {
        if self.entries.is_empty() {
            return;
        }
        let nodes: Vec<_> =
            node_datas.iter().map(|node_data| TestLoopNode { data, node_data }).collect();
        self.entries.retain_mut(|entry| {
            let node = match &entry.source {
                BlockSource::SlowestNode => {
                    let Some(node) = nodes
                        .iter()
                        .filter(|node| node.is_live())
                        .min_by_key(|node| node.head().height)
                    else {
                        return true;
                    };
                    node
                }
                BlockSource::Node(identifier) => {
                    nodes.iter().find(|node| node.node_data.identifier == *identifier).unwrap()
                }
            };

            let height = node.head().height;
            if entry.last_height == Some(height) {
                return true;
            }
            entry.last_height = Some(height);

            (entry.observer)(&ObservedBlock { observed_node: node, nodes: &nodes }).is_continue()
        });
    }
}
