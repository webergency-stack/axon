Name:           axon
Version:        0.1.0
Release:        1%{?dist}
Summary:        Axon Universal High-Performance Message Queue
License:        MIT OR Apache-2.0
URL:            https://github.com/webergency-stack/axon

Source0:        %{name}-%{version}.tar.gz

BuildRequires:  systemd-rpm-macros
Requires(pre):  shadow-utils
Requires(post): systemd
Requires(preun): systemd
Requires(postun): systemd

%description
Axon is a high-performance, multi-tenant distributed message broker
featuring 360-shard Multi-Raft consensus, 12-partition streams,
durable work queues with DLQ auto-routing, and an embedded web dashboard.

%prep
%setup -q

%build
# Pre-compiled binary release packaging

%install
rm -rf %{buildroot}
mkdir -p %{buildroot}/usr/local/bin
mkdir -p %{buildroot}%{_sysconfdir}/axon
mkdir -p %{buildroot}%{_unitdir}
mkdir -p %{buildroot}%{_sharedstatedir}/axon/data
mkdir -p %{buildroot}%{_localstatedir}/log/axon

install -m 755 axon-server %{buildroot}/usr/local/bin/axon-server
install -m 755 axon-cli %{buildroot}/usr/local/bin/axon-cli
install -m 640 axon.toml %{buildroot}%{_sysconfdir}/axon/axon.toml
install -m 644 axon.service %{buildroot}%{_unitdir}/axon.service

%pre
getent group axon >/dev/null || groupadd -r axon
getent passwd axon >/dev/null || \
    useradd -r -g axon -d %{_sharedstatedir}/axon -s /sbin/nologin \
    -c "Axon Message Queue Service Account" axon
exit 0

%post
%systemd_post axon.service

%preun
%systemd_preun axon.service

%postun
%systemd_postun_with_restart axon.service

%files
/usr/local/bin/axon-server
/usr/local/bin/axon-cli
%config(noreplace) %attr(0640, root, axon) %{_sysconfdir}/axon/axon.toml
%{_unitdir}/axon.service
%dir %attr(0750, axon, axon) %{_sharedstatedir}/axon/data
%dir %attr(0750, axon, axon) %{_localstatedir}/log/axon
