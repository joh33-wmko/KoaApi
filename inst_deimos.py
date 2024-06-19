'''
class for DEIMOS instrument
child of Instr class
'''

from pathlib import Path
from instrument import Inst
import os
from koa_functions import *

class DEIMOS(Inst):

    def __init__(self):

        name = 'DEIMOS'
        telnum = '2'
        super().__init__(name, telnum)

        self.drpdirectory = Path('/k2drpdata/DEIMOS_DRP')


    def do_get_keyword_number_drp(self, instrument, keyword, utdate, level, color, letter):
        """
        Returns the number of files names with a matching keyword 
        (substring within the file name) for DEIMOS in drpdata

        Using pathlib to create directories using the '/'.
        Example: self.drpdirectory / utdate / level / 'blue'
        creates a path similar to k2drpdata/KCWI_DRP/20240606/lev0/blue
        that can then be searched or check its existence.

        Uses search_all_num defined in koa_functions.py to find the number of 
        files with a keyword in the file name. 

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

        # for DEIMOS... level and color not used 
        color = None
        level = None
    

        # standard values
        num_keyword_files = 0
        message = ''
        status = 'SUCCESS'

        # if given date and is not used -> don't search
        if (utdate is not None and not((self.drpdirectory / utdate).exists())):
            message = f"DEIMOS NOT USED THAT NIGHT"
            status = 'UNSUCCESSFUL'

        # if there is no pypeit_files directory exists
        elif (not(self.drpdirectory / utdate / 'pypeit_files').exists()):
            message = 'DRP PIPELINE WAS NOT WORKING'
            status = 'UNSUCCESSFUL'

        # if nothing in pypesit_files directory -> nothing to search
        # os.listdir('directory') lists all the files in a given directory
        # and len() finds the length of the list (or how many files exist)
        elif (len(os.listdir(self.drpdirectory / utdate / 'pypeit_files')) == 0):
            message = 'NO PYPEIT FILES EXIST FOR THAT DATE'
            status = 'UNSUCCESSFUL'
            letter = ''

        # not given letter -> search all in current directory
        elif (letter == ""):
            num_keyword_files = search_all_num((self.drpdirectory / utdate / 'pypeit_files'), keyword)

        elif (letter != ""):
        # if given letter -> search specific letter directory ONLY
            path_string = f'keck_deimos_{letter}'

            # check and see if directory keck_deimos_A (or any letter exists)
            # if not -> don't search
            if not(self.drpdirectory / utdate / 'pypeit_files' / path_string).exists():
                message = 'NO DIRECTORY WITH THAT LETTER'
                status = 'UNSUCCESSFUL'

            # if there is -> search that directory     
            else:
                num_keyword_files = search_all_num((self.drpdirectory / utdate / 'pypeit_files' / path_string), keyword)
            
        # catch-all error
        else:
            return 'DIRECTORY ERROR order: INSTRUMENT / DATE / LETTER'

        return ({
            "number_of_keyword_files" : num_keyword_files,
            "instrument"              : instrument,
            "utdate"                  : utdate,
            "keyword"                 : keyword,
            "level"                   : level,
            "color"                   : color,
            "letter"                  : letter,
            "message"                 : message,
            "status"                  : status,
        })

    

    def do_get_image_type(self, utdate):
        """
        returns the imgage type of .fits files for DEIMOS object

        :param utdate: date that should be searched
        :type utdate: str
        :raises NonImplementedError
        """

        raise NotImplementedError()


    def do_get_compare_keyword_koa_drp(self, keyword, utdate, level):
        """
        Returns the difference between files with a specific key word 
        for drp and koa data

        :param keyword: the keyword to search
        :type keyword: str
        :param utdate: specific date to search
        :type utdate: str
        :param level: level of data to search
        :type level: str
        :return: dictionary of values
        :raises NonImplementedError
        """

        raise NotImplementedError()


    def do_get_keyword_number_koa(self, keyword, utdate, level):
        """

        Returns the number of files with a matching keyword for koadata

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :raises NonImplementedError
        """

        raise NotImplementedError

    
    def do_get_keyword_number_koa(self, keyword, utdate, level):
        """

        Returns the number of files with a matching keyword for koadata

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :raises NonImplementedError
        """

        raise NotImplementedError

    
    def do_get_compare_keyword_koa_drp(self, keyword, utdate, level):
        """
        Returns the difference between files with a specific key word 
        for drp and koa data

        :param keyword: the keyword to search
        :type keyword: str
        :param utdate: specific date to search
        :type utdate: str
        :param level: level of data to search
        :type level: str
        :raises NonImplementedError
        """

        raise NotImplementedError