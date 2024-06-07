'''
General parent instrument class
'''

class Inst:

    def __init__(self, name, telnum):
        
        self.name = name
        self.telnum = telnum

        self.directory = None
        self.level = None

    def get_keyword_number(self, keyword, utdate, level, color, letter):
        raise NotImplementedError()
