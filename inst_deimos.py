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

        self.directory = Path('/k2drpdata/DEIMOS_DRP')
        self.level = 'lev2'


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

        # for DEIMOS... level and color not used 

        # standard values
        num_keyword_files = 0
        message = 'no issues'

        # if not date -> search EVERYWHERE
        if (utdate == None):
            message = 'searched all areas...'
            num_keyword_files = search_all_num(self.directory, keyword)
        # if no pypeit_files -> can't search 
        elif (not(self.directory / utdate / 'pypeit_files').exists()):
            message = 'DRP PIPELINE WAS NOT WORKING'
        # if nothing in pypesit_files directory -> nothing to search
        elif (len(os.listdir(self.directory / utdate / 'pypeit_files')) == 0):
            message = 'NO PYPEIT FILES EXIST'
        # not given letter -> search all in current directory
        elif (letter == ""):
            print('-------------here')
            num_keyword_files = search_all_num((self.directory / utdate / 'pypeit_files'), keyword)
        elif (letter != ""):
        # if given letter -> search specific letter directory ONLY
            path_string = f'keck_deimos_{letter.upper()}'
            num_keyword_files = search_all_num((self.directory / utdate / 'pypeit_files' / path_string), keyword)
        # catch-all error
        else:
            return 'DIRECTORY ERROR\n order: INSTRUMENT / DATE / LETTER'

        return num_keyword_files, message
