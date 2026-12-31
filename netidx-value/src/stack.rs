use poolshark::local::LPooled;

/// A stack whose top element is held inline and the ones under it in a
/// buffer taken from the pool at the first push over a held top: one
/// that never holds two elements, as the decoder's over a scalar, takes
/// none.
pub(crate) struct Stack<T> {
    top: Option<T>,
    under: Option<LPooled<Vec<T>>>,
}

impl<T> Stack<T> {
    pub(crate) fn new() -> Self {
        Self { top: None, under: None }
    }

    pub(crate) fn push(&mut self, t: T) {
        if let Some(covered) = self.top.replace(t) {
            self.under.get_or_insert_with(LPooled::take).push(covered)
        }
    }

    pub(crate) fn pop(&mut self) -> Option<T> {
        match self.top.take() {
            Some(t) => Some(t),
            None => self.under.as_mut()?.pop(),
        }
    }

    pub(crate) fn last_mut(&mut self) -> Option<&mut T> {
        match self.top.as_mut() {
            Some(t) => Some(t),
            None => self.under.as_mut()?.last_mut(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.top.is_none() && self.under.as_ref().is_none_or(|under| under.is_empty())
    }
}
