#!/usr/bin/env python3
"""
Axon Debian / Ubuntu (.deb) Package Generator
Builds 100% compliant Debian/Ubuntu .deb packages for amd64 and arm64.
Zero external system dependencies (pure Python standard library).
"""

import os
import sys
import tarfile
import io

def get_cargo_version():
    with open("Cargo.toml", "r") as f:
        for line in f:
            if line.startswith("version"):
                return line.split('"')[1]
    return "0.1.0"

def create_tar_gz_bytes(file_entries):
    """
    Creates an in-memory tar.gz buffer from a list of dicts:
    [{ "name": "./path", "data": bytes_or_filepath, "mode": 0o755, "is_file": True }]
    """
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for entry in file_entries:
            name = entry["name"]
            mode = entry.get("mode", 0o644)
            is_file = entry.get("is_file", True)

            ti = tarfile.TarInfo(name=name)
            ti.uid = 0
            ti.gid = 0
            ti.uname = "root"
            ti.gname = "root"
            ti.mode = mode
            ti.mtime = 1730000000

            if entry.get("link_target"):
                ti.type = tarfile.SYMTYPE
                ti.linkname = entry["link_target"]
                tar.addfile(ti)
            elif is_file:
                if isinstance(entry["data"], (bytes, bytearray)):
                    content = entry["data"]
                    ti.size = len(content)
                    tar.addfile(ti, io.BytesIO(content))
                else:
                    file_path = entry["data"]
                    ti.size = os.path.getsize(file_path)
                    with open(file_path, "rb") as f:
                        tar.addfile(ti, f)
            else:
                ti.type = tarfile.DIRTYPE
                tar.addfile(ti)

    return buf.getvalue()

def make_ar_header(name, size, mode=0o100644, mtime=1730000000, uid=0, gid=0):
    """
    Creates a standard 60-byte Unix 'ar' member header.
    """
    name_field = name.ljust(16)[:16]
    mtime_field = str(mtime).ljust(12)[:12]
    uid_field = str(uid).ljust(6)[:6]
    gid_field = str(gid).ljust(6)[:6]
    mode_field = oct(mode)[2:].ljust(8)[:8]
    size_field = str(size).ljust(10)[:10]
    trailer = b'\x60\n'
    return (name_field + mtime_field + uid_field + gid_field + mode_field + size_field).encode('ascii') + trailer

def build_deb(arch, bin_dir, output_dir):
    deb_arch = "amd64" if arch in ("x86_64", "amd64") else "arm64"
    version = get_cargo_version()
    pkg_name = f"axon_{version}_{deb_arch}.deb"
    output_deb_path = os.path.join(output_dir, pkg_name)

    server_bin = os.path.join(bin_dir, "axon-server")
    cli_bin = os.path.join(bin_dir, "axon-cli")

    if not os.path.exists(server_bin):
        print(f"[!] Cannot build .deb for {arch}: {server_bin} does not exist.")
        return None

    print(f"[*] Packaging Debian/Ubuntu .deb for {deb_arch} (v{version})...")

    # 1. Prepare Control file and scripts
    with open("packaging/debian/control.template", "r") as f:
        control_content = f.read().replace("{{VERSION}}", version).replace("{{ARCH}}", deb_arch)

    with open("packaging/debian/postinst", "rb") as f:
        postinst_data = f.read()

    with open("packaging/debian/prerm", "rb") as f:
        prerm_data = f.read()

    with open("packaging/debian/postrm", "rb") as f:
        postrm_data = f.read()

    control_entries = [
        { "name": "./control", "data": control_content.encode("utf-8"), "mode": 0o644 },
        { "name": "./postinst", "data": postinst_data, "mode": 0o755 },
        { "name": "./prerm", "data": prerm_data, "mode": 0o755 },
        { "name": "./postrm", "data": postrm_data, "mode": 0o755 },
    ]
    control_tar_gz = create_tar_gz_bytes(control_entries)

    # 2. Prepare Data archive
    data_entries = [
        { "name": "./usr", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./usr/local", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./usr/local/bin", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./usr/local/bin/axon-server", "data": server_bin, "mode": 0o755, "is_file": True },
        { "name": "./etc", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./etc/axon", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./etc/axon/axon.toml", "data": "config/axon.production.toml", "mode": 0o640, "is_file": True },
        { "name": "./lib", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./lib/systemd", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./lib/systemd/system", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./lib/systemd/system/axon.service", "data": "packaging/axon.service", "mode": 0o644, "is_file": True },
        { "name": "./var", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./var/lib", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./var/lib/axon", "data": None, "mode": 0o750, "is_file": False },
        { "name": "./var/log", "data": None, "mode": 0o755, "is_file": False },
        { "name": "./var/log/axon", "data": None, "mode": 0o750, "is_file": False },
    ]

    if os.path.exists(cli_bin):
        data_entries.append({ "name": "./usr/local/bin/axon-cli", "data": cli_bin, "mode": 0o755, "is_file": True })
        data_entries.append({ "name": "./usr/local/bin/axon", "link_target": "axon-cli", "mode": 0o755, "is_file": False })

    data_tar_gz = create_tar_gz_bytes(data_entries)

    # 3. Assemble .deb in pure Python
    with open(output_deb_path, "wb") as deb:
        deb.write(b"!<arch>\n")

        # 1. debian-binary
        deb.write(make_ar_header("debian-binary", 4))
        deb.write(b"2.0\n")

        # 2. control.tar.gz
        deb.write(make_ar_header("control.tar.gz", len(control_tar_gz)))
        deb.write(control_tar_gz)
        if len(control_tar_gz) % 2 != 0:
            deb.write(b"\n")

        # 3. data.tar.gz
        deb.write(make_ar_header("data.tar.gz", len(data_tar_gz)))
        deb.write(data_tar_gz)
        if len(data_tar_gz) % 2 != 0:
            deb.write(b"\n")

    size_mb = os.path.getsize(output_deb_path) / (1024 * 1024)
    print(f"[✓] Created Debian/Ubuntu package: {output_deb_path} ({size_mb:.2f} MB)")
    return output_deb_path

if __name__ == "__main__":
    target_arch = sys.argv[1] if len(sys.argv) > 1 else "x86_64"
    bin_dir = sys.argv[2] if len(sys.argv) > 2 else f"dist/bin/{target_arch}"
    out_dir = sys.argv[3] if len(sys.argv) > 3 else "dist"

    os.makedirs(out_dir, exist_ok=True)
    build_deb(target_arch, bin_dir, out_dir)
