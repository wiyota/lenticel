//! `lenticel-plotd <socket>`: serves one empty in-memory Plot until it is killed.

use std::env;
use std::io;
use std::os::unix::net::UnixListener;

use lenticel_core::MemoryPlot;
use lenticel_harness::serve;

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(socket), None) = (args.next(), args.next()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: lenticel-plotd <socket>",
        ));
    };
    serve(&UnixListener::bind(socket)?, MemoryPlot::new())
}
