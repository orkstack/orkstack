# A failed run of resume-after-failure resumed from the terminal, run for real
# against the local stack by make site-media (site/media/run.sh), which wraps
# this tape once per theme with the output paths and a terminal theme made
# from ui/src/tokens.css.
#
# The setup is hidden: a neutral prompt in /work, resume-after-failure created
# (a no-op when it is stored already), and one run of it submitted and watched
# until it failed, its id kept in RUN. The take shows the resume's plan, and the
# resume itself, watched until the same run succeeds.

Set Shell "bash"
Set FontSize 22
Set Width 2400
Set Height 1500
Set Padding 48
Set Framerate 10
Set TypingSpeed 30ms
Set CursorBlink false

Hide
Type "export PS1='$ ' PATH=/work/bin:$PATH && cd /work"
Enter
Type "orkctl orkflow create examples/resume-after-failure.ork.yaml >/dev/null; RUN=$(orkctl run submit resume-after-failure -j | grep -o 'ork-[0-9a-z-]*' | head -1) && orkctl run watch $RUN >/dev/null 2>&1; clear"
Enter
Sleep 60s
Show

Type "orkctl run resume $RUN --dry-run"
Sleep 500ms
Enter
Sleep 5s

Type "orkctl run resume $RUN --reason 'deploy fixed' --yes --wait"
Sleep 500ms
Enter
# The resumed run takes about five seconds; then hold the result to read it.
Sleep 12s
# The poster: the same run resumed and SUCCEEDED, lossless.
Screenshot out/poster.png
Sleep 1s
