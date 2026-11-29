"""Select and verify the allocator loaded by the benchmark executable."""
import subprocess

def cmd(*args):
    return subprocess.check_output(args, text=True).strip()

PRELOAD = {
    "glibc": "",
    "jemalloc": "/opt/allocators/libjemalloc.so.2",
    "mimalloc": "/opt/allocators/libmimalloc.so.2",
}

def configure(env, allocator):
    env["LAB_ALLOCATOR_PRELOAD"] = PRELOAD[allocator]
    return env

def verify(container_id, allocator):
    # LD_PRELOAD can fail with a warning and still launch the executable.
    # Read the actual server process mappings, not those of a helper.
    maps = cmd("docker", "exec", container_id, "cat", "/proc/1/maps")
    loaded = {name: any(f"lib{name}.so" in line for line in maps.splitlines())
              for name in ("jemalloc", "mimalloc")}
    expected = {name: name == allocator for name in loaded}
    if loaded != expected:
        raise RuntimeError(f"Allocator mapping mismatch: {allocator}: {loaded}")
    binary = cmd("docker", "exec", container_id, "sha256sum", "/usr/local/bin/onecable").split()[0]
    versions = cmd("docker", "exec", container_id, "dpkg-query", "-W",
                   "libc6", "libjemalloc2", "libmimalloc2.0")
    return {"allocator": allocator, "loaded": loaded, "binary_sha256": binary, "packages": versions}
