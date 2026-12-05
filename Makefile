PYTHON ?= python3

.PHONY: start add delete pause resume killall clean

start:
	@$(PYTHON) ctl.py start

add:
	@$(PYTHON) ctl.py add "$(NODE)" "$(SONG)"

delete:
	@$(PYTHON) ctl.py delete "$(NODE)" "$(SONG)"

pause:
	@$(PYTHON) ctl.py pause "$(NODE)"

resume:
	@$(PYTHON) ctl.py resume "$(NODE)"

killall:
	@$(PYTHON) ctl.py killall

clean:
	@$(PYTHON) ctl.py clean
