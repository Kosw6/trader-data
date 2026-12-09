import re
from decimal import Decimal,InvalidOperation
from html.parser import HTMLParser

class Tables(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True);self.stack=[];self.tables=[];self.contexts=[];self.flow='';self.hidden=0
    def handle_starttag(self,tag,attrs):
        if tag in {'script','style'}:self.hidden+=1
        if self.hidden:return
        if tag=='table':self.stack.append({'rows':[],'row':None,'cell':None,'context':self.flow[-1200:]})
        elif self.stack and tag=='tr':self.stack[-1]['row']=[]
        elif self.stack and tag in {'td','th'}:self.stack[-1]['cell']=[]
    def handle_data(self,data):
        if not self.hidden:self.flow=(self.flow+' '+data)[-2000:]
        if not self.hidden and self.stack and self.stack[-1]['cell'] is not None:self.stack[-1]['cell'].append(data)
    def handle_endtag(self,tag):
        if tag in {'script','style'}:self.hidden=max(0,self.hidden-1);return
        if self.hidden or not self.stack:return
        item=self.stack[-1]
        if tag in {'td','th'} and item['cell'] is not None:
            if item['row'] is not None:item['row'].append(re.sub(r'\s+',' ',''.join(item['cell'])).strip())
            item['cell']=None
        elif tag=='tr' and item['row'] is not None:
            item['rows'].append(item['row']);item['row']=None
        elif tag=='table':
            item=self.stack.pop();self.tables.append(item['rows']);self.contexts.append(item['context'])

def numeric(cell):
    cell=cell.strip().replace('$','').replace(',','').replace('−','-')
    if not re.fullmatch(r'\(?-?\d+(?:\.\d+)?\)?',cell):return None
    try:return -Decimal(cell.strip('()')) if cell.startswith('(') else Decimal(cell.strip('()'))
    except InvalidOperation:return None