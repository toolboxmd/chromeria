Pod::Spec.new do |s|
  s.name = 'T3VoiceLive'
  s.version = '1.0.0'
  s.summary = 'Full-duplex hardware-AEC PCM16 audio engine for Promachos voice calls.'
  s.author = 'T3 Tools'
  s.homepage = 'https://t3tools.com'
  s.platform = :ios, '18.0'
  s.source = { :path => '.' }
  s.static_framework = true
  s.dependency 'ExpoModulesCore'
  s.source_files = '*.swift'
  s.frameworks = 'AVFoundation', 'AudioToolbox'
end
