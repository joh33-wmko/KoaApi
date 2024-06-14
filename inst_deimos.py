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

        self.k2drpdirectory = Path('/k2drpdata/DEIMOS_DRP')
        self.level = 'lev2'


    def do_get_keyword_number_k2drp(self, instrument, keyword, utdate, level, color, letter):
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
        :return: dictionary of all searched values
        :rtype: dict
        """

        # for DEIMOS... level and color not used 

        # standard values
        num_keyword_files = 0
        message = 'no issues'

        # change date into directory format (no dashes)
        if utdate is not None:
            utdate = utdate.replace('-','')

        # if given date and is not used -> don't search
        if (utdate is not None and not((self.k2drpdirectory / utdate).exists())):
            message = f"{instrument} NOT USED THAT NIGHT"
        elif (not(self.k2drpdirectory / utdate / 'pypeit_files').exists()):
            message = 'DRP PIPELINE WAS NOT WORKING'
        # if nothing in pypesit_files directory -> nothing to search
        elif (len(os.listdir(self.k2drpdirectory / utdate / 'pypeit_files')) == 0):
            message = 'NO PYPEIT FILES EXIST'
        # not given letter -> search all in current directory
        elif (letter == ""):
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate / 'pypeit_files'), keyword)
        elif (letter != ""):
        # if given letter -> search specific letter directory ONLY
            path_string = f'keck_deimos_{letter.upper()}'
            num_keyword_files = search_all_num((self.k2drpdirectory / utdate / 'pypeit_files' / path_string), keyword)
        # catch-all error
        else:
            return 'DIRECTORY ERROR\n order: INSTRUMENT / DATE / LETTER'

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

