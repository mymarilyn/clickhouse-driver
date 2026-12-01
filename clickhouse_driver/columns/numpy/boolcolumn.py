import numpy as np

from .base import NumpyNumericColumn


class NumpyBoolColumn(NumpyNumericColumn):
    dtype = np.dtype(np.bool_)
    ch_type = 'Bool'
