.PHONY: test demo install benchmark

install:
	python -m pip install -e ".[dev,analytics]"

test:
	PYTHONPATH=src python -m unittest discover -s tests -v

demo:
	PYTHONPATH=src python -m aqdata_quality demo --out-dir demo_output

benchmark:
	PYTHONPATH=src python -m aqdata_quality benchmark --files 4 --rows 500 --out benchmark.json
