import HeroSection from './components/sections/HeroSection';
import ProfileSection from './components/sections/ProfileSection';
import FeaturedProjectsSection from './components/sections/FeaturedProjectsSection';
import DataScienceProjectsSection from './components/sections/DataScienceProjectsSection';
import ExperienceSection from './components/sections/ExperienceSection';
import EducationSection from './components/sections/EducationSection';
import CertificationsSection from './components/sections/CertificationsSection';
import ContactSection from './components/sections/ContactSection';
import AnimatedSection from './components/AnimatedSection';

/**
 * Home Page
 * Main portfolio page with all sections
 */
export default function Home() {
  return (
    <>
      {/* Hero Section */}
      <AnimatedSection>
        <div className="min-h-screen flex items-center pt-20 md:pt-0 px-4 md:px-8">
          <div className="container-max w-full">
            <HeroSection />
          </div>
        </div>
      </AnimatedSection>

      {/* Profile Section */}
      <AnimatedSection>
        <ProfileSection />
      </AnimatedSection>

      {/* Featured Projects Section */}
      <AnimatedSection>
        <FeaturedProjectsSection />
      </AnimatedSection>

      {/* Data Science Projects Section */}
      <AnimatedSection>
        <DataScienceProjectsSection />
      </AnimatedSection>

      {/* Experience Section */}
      <AnimatedSection>
        <ExperienceSection />
      </AnimatedSection>

      {/* Education Section */}
      <AnimatedSection>
        <EducationSection />
      </AnimatedSection>

      {/* Certifications Section */}
      <AnimatedSection>
        <CertificationsSection />
      </AnimatedSection>

      {/* Contact Section */}
      <AnimatedSection>
        <ContactSection />
      </AnimatedSection>
    </>
  );
}
