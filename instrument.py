'''
General parent instrument class
'''

class Inst:

    def __init__(self, name, telnum):
        
        self.name = name
        self.telnum = telnum

        self.k2drpdirectory = None
        self.k2koadirectory = None
        self.level = None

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
        :raises NotImplementedError: if called by parent instrument class (not specific instrument)
        """
        raise NotImplementedError()
