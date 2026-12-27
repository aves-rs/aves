mod compose;
mod plugin;
mod returns;

use rmapi::platform::native::NativePlatform;

type RemarkableClient = rmapi::Client<NativePlatform>;

pub(super) use plugin::Plugin;
