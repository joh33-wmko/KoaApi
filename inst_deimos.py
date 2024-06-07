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
        telnum = 'k2'
        super().__init__(name, telnum)

        self.directory = Path('/k2drpdata/DEIMOS_DRP')
        self.level = 'lev2'

    def get_keyword_number(self, keyword, utdate, level, color, letter):

        message = 'no issues'
        num_keyword_files = 0

        if (utdate == None):
            message = 'searched all areas...'
            num_keyword_files = search_all_num(self.directory, keyword)
        elif (check_if_inst_used(self.directory, utdate)):
            message = 'DEIMOS not used that night'
        elif (not(self.directory / utdate / 'pypeit_files').exists()):
            message = 'drp pipline was not working'
        elif (len(os.listdir(self.directory / utdate / 'pypeit_files')) == 0):
            message = 'no pypeit files exist'
        elif (letter == None):
            num_keyword_files = search_all_num((self.directory / utdate / 'pypeit_files'), keyword)
        elif (letter is not None):
            path_string = f'keck_deimos_{letter.upper()}'
            num_keyword_files = search_all_num((self.directory / utdate / 'pypeit_files' / path_string), keyword)
        else:
            return 'DIRECTORY ERROR'

        return ({
         'instrument': self.name,
         "keyword": keyword,
         "message": message,
         "utdate": utdate,
         "num_keyword_files": num_keyword_files,
         "level": level,
         'letter': letter
         })
