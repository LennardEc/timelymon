# Renders docs/wikimedia-app.gif with VHS (https://github.com/charmbracelet/vhs):
# the demo application tools/wikimedia/demo.sh on the replayed Wikimedia trace.
# From the repository root, after `cargo build --release`:
#
#   vhs tools/wikimedia/app.tape

Output docs/wikimedia-app.gif

Set Shell "bash"
Set FontSize 18
Set Width 1280
Set Height 380
Set Padding 24
Set Framerate 20
Set TypingSpeed 35ms
Set Theme "Catppuccin Mocha"

Hide
Type "export PS1='$ ' && clear"
Enter
Show

Sleep 500ms
Type "cat tools/wikimedia/bot_speed.mfotl"
Sleep 300ms
Enter
Sleep 3.5s

Type "tools/wikimedia/demo.sh --replay data/Wikimedia/demo.jsonl.gz --speed 4 --lateness 10"
Sleep 400ms
Enter
Sleep 16s
Ctrl+C
Sleep 1.5s
