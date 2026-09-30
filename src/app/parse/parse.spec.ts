import { ComponentFixture, TestBed } from '@angular/core/testing';
import { Parse } from './parse';

describe('Parse', () => {
  let component: Parse;
  let fixture: ComponentFixture<Parse>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [Parse]
    })
      .compileComponents();

    fixture = TestBed.createComponent(Parse);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
