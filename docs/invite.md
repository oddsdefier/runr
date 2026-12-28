# Invite a worker over Tailscale

Use invite mode when the controller cannot SSH into the worker directly. Both machines need Tailscale, and the worker needs TCP access to the controller's temporary port.

[Configure the controller](../README.md#set-up-the-controller) with OpenSSL installed.
Bring a dedicated x86-64 or arm64 Linux worker with Python 3.12+ and [install runr](../README.md#install) there too. Keep `gh` credentials and `pools.json` on the controller only.

## Check the worker

```sh
runr probe
```

Compare the output against your [pool requirements](../README.md#customize-a-temporary-worker). For Docker jobs, verify local Docker access, BuildKit, and [bridge firewall rules](ssh.md#use-a-prepared-host).

## Send one invitation

[Queue a job](../README.md#queue-a-test-job), then issue a one-time invitation on the controller (add `--trusted-writer LOGIN` for private team/org repos with forking disabled):

```sh
runr offer alex/widget --output "$HOME/worker.invite"
```

Keep the terminal open and send the file over a private channel. Anyone with the file and port access can claim it within 10 minutes. Once claimed, the controller polls the queue every 30 seconds for up to 10 minutes.

On the worker, lock down permissions and join:

```sh
chmod 600 "$HOME/worker.invite"
runr join --file "$HOME/worker.invite"
```

For a disposable VM without Docker, pass `--mode native --disposable` and destroy the VM after the job:

```sh
chmod 600 "$HOME/worker.invite"
runr join --mode native --disposable --file "$HOME/worker.invite"
```

Delete both copies of the invitation afterward. If the handoff drops, check `runr status` or run `runr cleanup` before creating a new invite file.
