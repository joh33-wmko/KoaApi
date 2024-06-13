'''
class for KCWI instrument
child of Instr class
'''

from pathlib import Path
from instrument import Inst
from koa_functions import *
import astropy
from astropy.io import fits
import os



class KCWI(Inst):

    def __init__(self):
        name = 'KCWI'
        telnum = '2'
        super().__init__(name, telnum)

        self.directory = Path('/k2drpdata/KCWI_DRP')
        self.k2koadirectory = Path('/k2koadata/KCWI')

    def get_keyword_number(self, keyword, utdate, level, color, letter):
        """
        Returns the number of files with a matching keyword.

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :param color: color to be searched (for KCWI), optional
        :type color: str
        :param letter: letter to be searched (for DEIMOS), optional
        :type letter: str
        :return: integer of amount of matching file names and string message
        :rtype: int, str
        """

        # for KCWI... letter is not used 

        # standard values
        num_keyword_files = 0
        message = 'no issues'

        # turn number into name of level directory for path
        if (level is not None):
            if '1' in level:
                level = "lev1"
            elif '2' in level:
                level = "lev2"
            elif '0' in level:
                level = 'lev0'

        # no date given -> search EVERYWHERE
        if (utdate == None):
            level = None
            message = 'searched all KCWI areas...'
            num_keyword_files = search_all_num(self.directory, keyword)
        # if no given level of data -> search all levels of data
        elif (level == None):
            num_keyword_files = search_all_num((self.directory / utdate), keyword)
        # there is a level but no existing directory -> no data exists
        elif (level != "" and not(self.directory / utdate / level).exists()):
            message = "NO DATA AT THAT LEVEL FOR GIVEN DATE"
            num_keyword_files = 0
        # given level but no color -> search all data in lev directory
        elif (level is not None and color == ""):
            num_keyword_files = search_all_num((self.directory / utdate / level), keyword)
        # search for blue and blue directory exists -> search
        elif(('BLUE' in color) and (self.directory / utdate / level / 'blue').exists()):
            num_keyword_files = search_all_num((self.directory / utdate / level / 'blue'), keyword)
        # search for red and red directory exists -> search
        elif(('RED' in color) and (self.directory / utdate / level / 'red').exists()):
            num_keyword_files = search_all_num((self.directory / utdate / level / 'red'), keyword)
        # search for red and red directory does not exist -> only blue that date
        elif((not(self.directory / utdate / level / 'blue').exists()) and ('RED' in color)):
            message = 'ONLY BLUE USED THAT NIGHT'
            num_keyword_files = 0
        # search for blue and blue directory does not exist -> blue WAS used that night -> search
        elif((not(self.directory / utdate / level / 'blue').exists()) and ('BLUE' in color)):
            num_keyword_files = search_all_num((self.directory / utdate / level), keyword)
        # catch all error
        else:
            return 'DIRECTORY ERROR\n order: INSTRUMENT / DATE / LEVEL / COLOR'

        return num_keyword_files, message

    def get_imagetype(self, utdate):

        # put date in directory format
        if utdate is not None:
            utdate = utdate.replace('-','')
        
        # dict to store KOAIDS and corresponding .fits image type
        types = {}

        # directory where .fits files are located
        directory = self.k2koadirectory / utdate / 'lev0'

        # if the directory exists -> make a list of all the fits file names
        if (directory.exists()):
            fits_files = []
            for dirpath, dirnames,filenames in os.walk(directory):
                for file in filenames:
                    # if the file descriptor matches fits
                    if file.endswith('.fits.gz') or file.endswith('.fits'):
                        fits_files.append(file)
            
            # open each file -> grab koaid and image type and put into dict
            for file in fits_files:
                with fits.open(directory / file) as f:
                    # if KCWI blue -> field name is 'IMTYPE'
                    if 'KB' in f[0].header['KOAID']:
                        types[file] = f[0].header['IMTYPE']
                    # if red -> field name is 'KOAIMTYPE'
                    else:
                        types[file] = f[0].header['KOAIMTYP']

        return types



