'''
class for KCWI instrument
child of Instr class
'''

from pathlib import Path
from instrument import Inst
from koa_functions import *

class KCWI(Inst):

    def __init__(self):
        name = 'KCWI'
        telnum = 'k2'
        super().__init__(name, telnum)

        self.directory = Path('/k2drpdata/KCWI_DRP')

    def get_keyword_number(self, keyword, utdate, level, color, letter):

         num_keyword_files = 0
         message = 'no issues'

         # level
         if '1' in level:
             level = "lev1"
         elif '2' in level:
             level = "lev2"
         elif '0' in level:
             level = 'lev0'

         # find number of files with keyword in name
         if (utdate == None):
             level = None
             message = 'searched all areas...'
             num_keyword_files = search_all_num(self.directory, keyword)
         elif (check_if_inst_used(self.directory, utdate)):
             message = 'KCWI not used that night'
             level = None
         elif (level == None):
             num_keyword_files = search_all_num((self.directory / utdate), keyword)
         elif(('blue' in color or 'BLUE' in color) and (self.directory / utdate / level / 'blue').exists()):
             num_keyword_files = search_all_num((self.directory / utdate / level / 'blue'), keyword)
         elif(('red' in color or 'RED' in color) and (self.directory / utdate / level / 'red'). exists()):
             num_keyword_files = search_all_num((self.directory / utdate / level / 'red'), keyword)
         elif((not(self.directory / utdate / level / 'blue').exists()) and ('red' in color or 'RED' in color)):
             message = 'only blue used that night'
             level = None
         elif((not(self.directory / utdate / level / 'blue').exists()) and ('blue' in color or 'BLUE' in color)):
             num_keyword_files = search_all_num((self.directory / utdate / level), keyword)
         else:
             return 'DIRECTORY ERROR'

         return ({
             'instrument': f'{self.name}-{color}', 
             "keyword": keyword,
             "message": self.message,
             "utdate": utdate,
             "num_keyword_files": num_keyword_files,
             "level": level
         })
