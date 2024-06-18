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

        self.k2drpdirectory = Path('/k2drpdata/KCWI_DRP')
        self.k2koadirectory = Path('/k2koadata/KCWI')

    def do_get_keyword_number_k2drp(self, instrument, keyword, utdate, level, color, letter):
        """
        Returns the number of files names with a matching keyword 
        (substring within the file name) for an instrumnet in k2drpdata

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
        :return: dictionary of all searched values
        :rtype: dict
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

        # change date into directory format (no dashes)
        if utdate is not None:
            utdate = utdate.replace('-','')

        # if given date and is not used -> don't search
        if (utdate is not None and not((self.k2drpdirectory / utdate).exists())):
            message = f"{instrument} NOT USED THAT NIGHT"

        # if no given level of data -> search all levels of data
        elif (level == None):
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate), keyword)

        # there is a level but no existing directory -> no data exists
        elif (level != "" and not(self.k2drpdirectory / utdate / level).exists()):
            message = "NO DATA AT THAT LEVEL FOR GIVEN DATE"

        # given level but no color -> search all data in lev directory
        elif (level is not None and color == ""):
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate / level), keyword)

        # search for blue and blue directory exists -> search
        elif(('BLUE' in color) and (self.k2drpdirectory / utdate / level / 'blue').exists()):
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate / level / 'blue'), keyword)

        # search for red and red directory exists -> search
        elif(('RED' in color) and (self.k2drpdirectory / utdate / level / 'red').exists()):
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate / level / 'red'), keyword)

        # search for red and red directory does not exist -> only blue that date
        elif((not(self.k2drpdirectory / utdate / level / 'blue').exists()) and ('RED' in color)):
            message = 'ONLY BLUE USED THAT NIGHT'

        # search for blue and blue directory does not exist -> blue WAS used that night -> search
        elif((not(self.k2drpdirectory / utdate / level / 'blue').exists()) and ('BLUE' in color)):
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate / level), keyword)

        # catch all error
        else:
            raise ValueError("'DIRECTORY ERROR\n order: INSTRUMENT / DATE / LEVEL / COLOR'") 

        return ({
            "number of keyword files" : num_keyword_files,
            "instrument"              : instrument,
            "utdate"                  : utdate,
            "keyword"                 : keyword,
            "level"                   : level,
            "color"                   : color,
            "letter"                  : letter,
            "message"                 : message
        })


    def get_imagetype(self, utdate):
        """
        returns the imgage type of .fits files for a KCWI object

        :param utdate: date that should be searched
        :type utdate: str
        :return: dictionary of form {'koaid' : 'image type'} both strs
        :rtype: dict
        """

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
                        types[file] = f[0].header['IMTYPE'] # koaimtype
                    # if red -> field name is 'KOAIMTYPE'
                    else:
                        types[file] = f[0].header['KOAIMTYP']

        return types

    
    def do_get_compare_keyword_koa_drp(self, keyword, utdate, level):
        """
        Returns the difference between files with a specific key word 
        for KCWI drp and koa data

        :param keyword: the keyword to search
        :type keyword: str
        :param utdate: specific date to search
        :type utdate: str
        :param level: level of data to search
        :type level: str
        :return: dictionary of values
        :rtype: dict
        """

        # if no keyword -> cannot call function
        if keyword == None:
            return {"message": "NO KEYWORD GIVEN"}

        # get the number of keywords for drpdata and koadata for same parameters
        k2drp_info = self.do_get_keyword_number_k2drp(self.name, keyword, utdate, level, color="",letter="")
        k2koa_info = self.do_get_keyword_number_k2koa(keyword, utdate, level)

        # extract the number of keyword files from the returned dict
        k2drp_num = k2drp_info['number of keyword files']
        k2koa_num = k2koa_info['number of keyword files']

        # extract the message 
        # to further explain why the difference exists
        k2drp_message = k2drp_info['message']
        k2koa_message = k2koa_info['message']

        # subtract and || to find the difference between the two
        difference = abs(k2drp_num - k2koa_num)

        return ({
            "keyword" : keyword,
            "utdate": utdate,
            "number in k2drp": k2drp_num,
            "k2drp message": k2drp_message,
            "number in k2koa": k2koa_num,
            "k2koa message": k2koa_message,
            "difference": difference
        })


    def do_get_keyword_number_k2koa(self, keyword, utdate, level):
        """

        Returns the number of files with a matching keyword for k2koadata

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :return: integer of amount of matching file names and string message
        :rtype: int, str
        """

        # standard values
        num_keyword_files = 0
        message = 'no issues'

        # turn number into name of level directory for path
        if (level is not None):
            if '1' in level:
                level = "lev1"
            elif '2' in level:
                level = "lev2"

        # change date into directory format (no dashes)
        if utdate is not None:
            utdate = utdate.replace('-','')

        # if given date and is not used -> don't search
        if (utdate is not None and not((self.k2koadirectory / utdate).exists())):
            message = f"NO KOA DATA FOR THAT NIGHT FOR KCWI"
        # if no given level of data -> search all levels of data
        elif (level == None):
            num_keyword_files = search_all_num((self.k2koadirectory / utdate), keyword)
        # there is a level but no existing directory -> no data exists
        elif (level != "" and not(self.k2koadirectory / utdate / level).exists()):
            message = "NO DATA AT THAT LEVEL FOR GIVEN DATE"
            num_keyword_files = 0
        # all correct directory information for koa -> search
        elif ((self.k2koadirectory / utdate / level).exists()):
            num_keyword_files = search_all_num((self.k2koadirectory / utdate / level), keyword)
        # catch all error
        else:
            return 'DIRECTORY ERROR\n order: INSTRUMENT / DATE / LEVEL / COLOR'
        
        return ({
            "number of keyword files" : num_keyword_files,
            "instrument"              : 'KCWI',
            "utdate"                  : utdate,
            "keyword"                 : keyword,
            "level"                   : level,
            "message"                 : message
        })




       




