import importlib
import pkgutil
try:
    m = importlib.import_module('kafka')
    print('kafka module file:', getattr(m, '__file__', m))
    print('kafka package path:', getattr(m, '__path__', None))
    print('submodules:')
    if getattr(m, '__path__', None):
        for r in pkgutil.iter_modules(m.__path__):
            print(' -', r.name)
except Exception as e:
    print('ERROR:', e)
