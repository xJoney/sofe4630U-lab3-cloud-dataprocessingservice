# Copyright 2017 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


import argparse
import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions


class SmartMeterDoFn(beam.DoFn):
  def process(self, element):
    
    # if no temp/pressure, skip
    if element.get('temperature') is None or element.get('pressure') is None:
      return []
    
    # Convert units
    element['pressure'] = element['pressure'] / 6.895
    element['temperature'] = (element['temperature'] * 1.8) + 32
    element['unit_system'] = 'Imperial (psi/F)'
    
    # Return list
    return [element]

            
def run(argv=None):
  parser = argparse.ArgumentParser(formatter_class=argparse.ArgumentDefaultsHelpFormatter)
  parser.add_argument('--input', dest='input', required=True,
                      help='Input Pub/Sub topic to read from.')
  parser.add_argument('--output', dest='output', required=True,
                      help='Output Pub/Sub topic to write to.')
  
  known_args, pipeline_args = parser.parse_known_args(argv)
  pipeline_options = PipelineOptions(pipeline_args)
  pipeline_options.view_as(SetupOptions).save_main_session = True
  
  with beam.Pipeline(options=pipeline_options) as p:
    measurements = (p 
        | "Read from Pub/Sub" >> beam.io.ReadFromPubSub(topic=known_args.input)
        | "toDict" >> beam.Map(lambda x: json.loads(x)))
        
    processed = measurements | 'Filter and Convert' >> beam.ParDo(SmartMeterDoFn())
    
    (processed 
        | 'to byte' >> beam.Map(lambda x: json.dumps(x).encode('utf8'))
        | 'to Pub/sub' >> beam.io.WriteToPubSub(topic=known_args.output))
        
if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  run()