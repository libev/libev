/*
 * Copyright 2026 Ada Morgan, John Regan and the libev contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use crate::entities::channel::middleman::BufferedChannel;

/// Filter function for the messages of a [`ListenerAdapter`].
///
/// The filter decides based on the provided message whether the listener should handle it.
///
/// [`ListenerAdapter`]: crate::hooks::ListenerAdapter
pub struct BufferedFilter<I, N, P>(fn(&mut BufferedChannel<N, P>, &I) -> bool);

impl<I, N, P> BufferedFilter<I, N, P> {
    /// Handle all messages.
    pub const ALL: Self = Self(|_, _| true);
    /// Do not handle any messages.
    pub const NONE: Self = Self(|_, _| false);

    /// Creates a new filter which decides with the provided function.
    pub fn new(filter: fn(&mut BufferedChannel<N, P>, &I) -> bool) -> Self {
        Self(filter)
    }

    /// Decides whether the specified message should be handled, returns `true` if it should.
    pub fn filter(&self, channel: &mut BufferedChannel<N, P>, message: &I) -> bool {
        (self.0)(channel, message)
    }
}
