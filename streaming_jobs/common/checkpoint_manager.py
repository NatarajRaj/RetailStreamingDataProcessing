import os


def get_checkpoint_path(base_path, stream_name):

    path = os.path.join(base_path, stream_name)

    if not os.path.exists(path):
        os.makedirs(path)

    return path