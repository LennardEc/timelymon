# Renders docs/wikimedia-raw.gif with VHS (https://github.com/charmbracelet/vhs):
# TimelyMon itself on the replayed Wikimedia trace. From the repository root,
# after `cargo build --release`:
#
#   vhs tools/wikimedia/raw.tape

Output docs/wikimedia-raw.gif

Set Shell "bash"
Set FontSize 18
Set Width 1280
Set Height 520
Set Padding 24
Set Framerate 20
Set TypingSpeed 25ms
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

Type "python3 tools/wikimedia/demo_trace.py --replay data/Wikimedia/demo.jsonl.gz --speed 4 --lateness 10 \"
Enter
Type@15ms "  | ./target/release/timelymon tools/wikimedia/bot_speed.mfotl -s tools/wikimedia/demo.sig -m 1 --eager-steps"
Sleep 500ms
Enter
Sleep 13s
Ctrl+C
Sleep 2s
