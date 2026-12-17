#!/bin/bash

# Ensure the 'recordfanout' session exists
if ! tmux has-session -t recordfanout 2>/dev/null; then
  # Create a new session named 'recordfanout', detached
  cd /workspaces/recordfanout
  tmux new-session -d -s recordfanout
fi
