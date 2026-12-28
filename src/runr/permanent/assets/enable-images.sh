install -m 644 "$target"/ci-images.{service,timer} /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now ci-images.timer >&2
