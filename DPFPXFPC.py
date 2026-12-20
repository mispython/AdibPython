# Guarantee every folder path ends with '/', since several functions
# build paths by plain string concatenation.
PATHS = {k: v.rstrip('/') + '/' for k, v in PATHS.items()}
