"""Linux launcher for raw processing components in the qualified Biznet release."""
import ctypes as c
import errno
import importlib.util
import os
from pathlib import Path
import platform
import runpy
import socket
import sys


SYSTEM_CA_BUNDLE = Path('/etc/ssl/certs/ca-certificates.crt')


class Ruleset(c.Structure):
    _fields_ = [('filesystem', c.c_uint64), ('network', c.c_uint64)]


class PathRule(c.Structure):
    _pack_ = 1
    _fields_ = [('access', c.c_uint64), ('parent', c.c_int)]


class PortRule(c.Structure):
    _fields_ = [('access', c.c_uint64), ('port', c.c_uint64)]


class Comparison(c.Structure):
    _fields_ = [('argument', c.c_uint), ('operation', c.c_int),
                ('first', c.c_uint64), ('second', c.c_uint64)]


def checked(result):
    if result < 0:
        raise OSError(c.get_errno() or errno.EPERM, 'Component isolation unavailable')
    return result


def restrict(executable, model, shared):
    if platform.machine() != 'x86_64':
        raise RuntimeError('This release requires the qualified x86_64 Linux host')
    libc = c.CDLL(None, use_errno=True)
    seccomp = c.CDLL('libseccomp.so.2')
    create, add_rule, restrict_self = 444, 445, 446
    if checked(libc.syscall(create, 0, 0, 1)) < 4:
        raise RuntimeError('Landlock ABI 4 is required')
    rules = Ruleset((1 << 15) - 1, 3)
    descriptor = checked(libc.syscall(create, c.byref(rules), c.sizeof(rules), 0))
    try:
        readable = [executable, Path(sys.base_prefix), Path(sys.prefix),
                    Path('/usr/lib'), Path('/usr/lib64'), Path('/dev/urandom'),
                    Path('/etc/ld.so.cache'), Path('/etc/localtime')]
        if model:
            readable.extend([shared, SYSTEM_CA_BUNDLE, Path('/etc/hosts'),
                             Path('/etc/nsswitch.conf'), Path('/etc/resolv.conf'),
                             Path('/etc/gai.conf')])
        for path in readable:
            if not path.exists():
                continue
            fd = os.open(path.resolve(), os.O_PATH | os.O_CLOEXEC)
            try:
                access = 1 | 4 | (8 if path.is_dir() else 0)
                checked(libc.syscall(add_rule, descriptor, 1, c.byref(PathRule(access, fd)), 0))
            finally:
                os.close(fd)
        if model:
            checked(libc.syscall(add_rule, descriptor, 2, c.byref(PortRule(2, 443)), 0))
        checked(libc.prctl(38, 1, 0, 0, 0))
        checked(libc.prctl(4, 0, 0, 0, 0))
        checked(libc.syscall(restrict_self, descriptor, 0))
    finally:
        os.close(descriptor)

    seccomp.seccomp_init.restype = c.c_void_p
    seccomp.seccomp_syscall_resolve_name.argtypes = [c.c_char_p]
    seccomp.seccomp_rule_add_array.argtypes = [c.c_void_p,c.c_uint32,c.c_int,c.c_uint,c.POINTER(Comparison)]
    seccomp.seccomp_load.argtypes = [c.c_void_p]
    seccomp.seccomp_release.argtypes = [c.c_void_p]
    context = seccomp.seccomp_init(0x7fff0000)
    if not context:
        raise RuntimeError('Seccomp initialization failed')
    try:
        deny = 0x00050000 | errno.EPERM
        rules = {name: [] for name in ('ptrace','process_vm_readv','process_vm_writev','pidfd_getfd',
                                       'io_uring_setup','kill','tkill','tgkill','pidfd_send_signal')}
        if model:
            # Only IPv4 and IPv6 sockets. Landlock separately restricts TCP ports.
            for domain in range(socket.AF_INET6):
                if domain != socket.AF_INET:
                    predicates = (Comparison * 1)(Comparison(0, 4, domain, 0))
                    checked(seccomp.seccomp_rule_add_array(context, deny,
                        seccomp.seccomp_syscall_resolve_name(b'socket'), 1, predicates))
            predicates = (Comparison * 1)(Comparison(0, 6, socket.AF_INET6, 0))
            checked(seccomp.seccomp_rule_add_array(context, deny,
                seccomp.seccomp_syscall_resolve_name(b'socket'), 1, predicates))
        else:
            rules['socket'] = []
        for name in rules:
            checked(seccomp.seccomp_rule_add_array(context, deny,
                seccomp.seccomp_syscall_resolve_name(name.encode()), 0, None))
        checked(seccomp.seccomp_load(context))
    finally:
        seccomp.seccomp_release(context)


def load_common(package):
    # The package directory is readable, but listing its parent is deliberately
    # denied. Load this one package by path without adding that parent to sys.path.
    spec = importlib.util.spec_from_file_location(
        'biznet_common', package / '__init__.py',
        submodule_search_locations=[str(package)],
    )
    if spec is None or spec.loader is None:
        raise ImportError('The installed Common package is unavailable')
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)


if __name__ == '__main__':
    script, mode, common_path = sys.argv[1:]
    executable = Path(script).resolve(strict=True)
    model = mode == 'model'
    shared = Path(common_path).resolve(strict=True)
    restrict(executable, model, shared)
    if model:
        os.environ['SSL_CERT_FILE'] = str(SYSTEM_CA_BUNDLE)
        load_common(shared)
    sys.argv = [str(executable)]
    runpy.run_path(str(executable), run_name='__main__')
