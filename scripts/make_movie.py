#!/usr/bin/env python
'''
If FFMpeg is installed, it is simple to make movies out of a series
of PyBats PNG files.  Just use this script!  It's not just for PyBats;
it should work with any image series.

This script will combine any files you give it (usual Linux wildcard 
characters accepted) with the FFMpeg command to create a movie.

As an intermediate step to making the movie, this script places
the image files into /tmp/.  If this location is unavailable, use
the -t option to change it.

Usage:
make_movie.py [options] [files]

Options:

-h or -help:
     Print this help information.

-t=[directory]:
     Change the temporary directory.  Default is /tmp/

-r=[integer]:
     Set the frame rate for the movie.  Default is 25.

-o=[file name]:
     Set the output file name.  Note that the extension sets the
     output format, so always include it!  .mpg, .mp4, and .avi
     all work well with the latter two being necessary for non-
     standard frame rates and the first two being preferrable for
     portability.  Default name is 'movie.mpg'.

The frames are scaled to 1920 pixels wide (keeping the height even) and
encoded as yuv420p, so that browsers play the movie whatever the size of the
image files.

Once the movie is made, its caption is written next to it (the movie file
name with the extension .txt): the timeline (number of frames, frame rate,
duration, first and last frame), the frames in order and, if the first
frame has a caption file (.txt) next to it, that caption, which describes
the map projection, background, statistics and data sources.

'''

import sys
import glob
import os
import shutil

# Movie width in pixels: browsers play H.264 only up to level 5.2, about 8.9
# million pixels per frame, while the 600 ppi map frames are up to 3900 wide.
MOVIE_WIDTH = 1920


def caption(files, rate, outfile):
    """Caption of the movie ``outfile`` made of the image ``files``, in order, at ``rate``
    frames per second."""
    names = [os.path.basename(name) for name in files]
    frames = '1 frame' if len(files) == 1 else f'{len(files)} frames'
    lines = [
        f"Movie {os.path.basename(outfile)}: {frames} at {rate} frames per second, "
        f"{len(files) / rate:g} s long, from {names[0]} (first frame) to {names[-1]} "
        "(last frame).",
        f"Each frame is one of the PNG files listed below, scaled to {MOVIE_WIDTH} pixels wide "
        f"and shown for {1 / rate:g} s in the order listed.",
    ]
    first_caption = os.path.splitext(files[0])[0] + '.txt'
    if os.path.isfile(first_caption):
        with open(first_caption) as first:
            lines += ['', f'Caption of the first frame ({names[0]}):', first.read().strip()]
    lines += ['', 'Frames (start time in the movie, file):']
    lines += [f'{index / rate:.2f} s  {name}' for index, name in enumerate(files)]
    return '\n'.join(lines) + '\n'


def write_caption(files, rate, outfile):
    """Write the caption of the movie ``outfile`` next to it, as ``outfile`` with suffix .txt."""
    path = os.path.splitext(outfile)[0] + '.txt'
    with open(path, 'w') as text:
        text.write(caption(files, rate, outfile))
    return path


def main():
    # Default/initial values:
    files = []
    rate=25
    tmp = '/tmp/'
    outfile = 'movie.mpg'

    for option in sys.argv[1:]:
        # Handle options:
        if option[0] == '-':
            if option == '-h' or option == '-help':
                print(__doc__)
                exit()
            if option[0:2] == '-r':
                loc = option.rfind('=')
                rate = int(option[loc+1:])
            if option[0:2] == '-o':
                loc = option.rfind('=')
                outfile = option[loc+1:]
            if outfile[0:2] == '-t':
                loc = option.rfind('=')
                tmp = option[loc+1:]
                if tmp[-1] != '/':
                    tmp = tmp + '/'
        # Search for files that match option.
        else:
            files = files + glob.glob(option)

    if len(files) == 0:
        exit()

    # Move files
    for i, ifile in enumerate(files):
        shutil.copyfile(ifile, '%simg_%08d.png' % (tmp,i))

    # Make movie
    command = ('ffmpeg -r %i -i %simg_%%08d.png -vf scale=%i:-2 -pix_fmt yuv420p -b:v 2400k %s'
               % (rate, tmp, MOVIE_WIDTH, outfile))
    print(command)
    status = os.system(command)
    # Remove temp files.
    for ifile in glob.iglob('/tmp/img_*.png'):
        os.remove(ifile)
    # Caption the movie that was made.
    if status == 0:
        print('caption: %s' % write_caption(files, rate, outfile))


if __name__ == '__main__':
    main()
