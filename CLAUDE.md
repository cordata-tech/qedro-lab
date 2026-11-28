# qedro-lab — working notes

@AGENTS.md

- Commit identity is `laszlo@cordata.tech`, signed, set in this repository's jj config;
  no assistant commit trailers. jj is colocated with git. The maintainer commits to
  `main` directly.
- Captures from here feed `cordata-qedro/tests/fixtures/`, each with a README naming
  its versions and the command that produced it.
- Marquez runs under amd64 emulation on Apple silicon, so it is slow to start and slow
  to answer; that is what surfaced the duplicate-event finding.
- Every issue has a milestone and is on the board from the moment it is filed: a
  milestone of this repository, titled as qedro's (Pilot-ready so far), with
  `--milestone`, and the organisation's *Qedro* project with
  `gh project item-add 4 --owner cordata-tech --url <issue>`. One that fits no
  milestone is a question for the maintainer. Check with
  `gh issue list --search "is:open no:milestone"`.
