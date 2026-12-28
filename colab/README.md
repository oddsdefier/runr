# Run one job on Google Colab

Use a paid Colab plan that permits worker jobs and keep a positive compute balance.
Review [Google's restrictions](https://research.google.com/colaboratory/faq.html#limitations-and-restrictions) first; a balance check does not verify plan terms.

The controller boots a fresh Colab VM for one job outside your tailnet and stops it when the job ends. Jobs run natively (no Docker or database services), so leave Drive and notebook secrets disconnected.

## Sign in on the controller

[Set up the controller](../README.md#set-up-the-controller), then install [Google's Colab CLI](https://github.com/googlecolab/google-colab-cli):

```sh
uv tool install google-colab-cli==0.8.1
colab usage
```

On a headless server without a keyring, authenticate through `gcloud` instead in a private terminal:

```sh
gcloud auth application-default login \
  --scopes=openid,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/userinfo.email,https://www.googleapis.com/auth/colaboratory
colab --auth=adc usage
```

`runr-colab` detects ADC credentials automatically. Pass `--auth adc` or `--auth oauth2` to force one.

## Start a job

Print the test workflow offline (uses the dedicated `colab-widget` label), [queue it](../README.md#queue-a-test-job), then launch:

```sh
runr-colab alex/widget --workflow
runr-colab alex/widget
```

An empty queue skips Colab. Before allocating a VM, `runr-colab` checks repo trust and verifies a positive compute balance.
Pass `--gpu T4` (or `L4`, `G4`, `A100`) for a GPU runtime, or set `"gpu": true` in a [named pool](../README.md#customize-a-temporary-worker) (defaults to `G4`). Add `--trusted-writer LOGIN` for private team/org repos with forking disabled.

Keep the terminal open (5 minutes allowed for setup, 45 minutes for execution). `job.json` is unlinked before the runner starts, and the VM stops in a `finally` block when the command exits. Google can reclaim a VM mid-job.

If cleanup fails, stop the session manually with the session name printed at startup (omit `--auth=adc` for keyring logins):

```sh
colab --auth=adc stop -s SESSION
colab --auth=adc usage
```

## Manual notebook mode

Use [Colab.ipynb](Colab.ipynb) if you prefer moving the handoff file yourself. Manual mode skips the balance check.

1. Open [Colab.ipynb](Colab.ipynb) in a fresh private runtime with Drive disconnected.
2. Queue a job with the Colab label.
3. Generate the handoff file on the controller:

```sh
runr-colab alex/widget --manual --output "$HOME/job.json"
```

Run the notebook cell once and upload `job.json`. The notebook checks the `worker.py` SHA-256 against this version of `runr` before running. Delete the runtime and both copies of `job.json` afterward, even if the job fails.
